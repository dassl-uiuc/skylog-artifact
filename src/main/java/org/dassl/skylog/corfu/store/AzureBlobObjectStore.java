package org.dassl.skylog.corfu.store;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import com.azure.core.http.HttpClient;
import com.azure.core.http.okhttp.OkHttpAsyncHttpClientBuilder;
import com.azure.core.util.BinaryData;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.blob.BlobClient;
import com.azure.storage.blob.BlobContainerClient;
import com.azure.storage.blob.BlobServiceClient;
import com.azure.storage.blob.BlobServiceClientBuilder;
import com.azure.storage.blob.models.BlobItem;
import com.azure.storage.blob.models.BlobRange;
import com.azure.storage.blob.models.ListBlobsOptions;
import com.azure.storage.blob.options.BlobInputStreamOptions;

/**
 * An {@link ObjectStore} on Azure Blob Storage.
 *
 * <p>Uses OkHttp rather than the SDK's default Netty transport, for the same reason the S3 backend
 * uses Apache HTTP: an unshaded Netty on this classpath would contend with the one ZooKeeper
 * already brings and the one gRPC deliberately shades away from. Azure discovers this transport
 * through {@code META-INF/services}, which is why the shade plugin's {@code
 * ServicesResourceTransformer} matters here as well as for gRPC.
 *
 * <p>Identity comes from the ambient chain -- a VM managed identity in the deployment -- so no
 * secret appears in the server's properties file. A connection string is accepted instead for
 * local use against Azurite.
 */
public final class AzureBlobObjectStore implements ObjectStore {

    private final BlobContainerClient container;

    public AzureBlobObjectStore(String endpoint, String containerName, String connectionString,
                                long timeoutMillis) {
        HttpClient http = new OkHttpAsyncHttpClientBuilder()
                .connectionTimeout(Duration.ofMillis(timeoutMillis))
                .readTimeout(Duration.ofMillis(timeoutMillis))
                .build();

        BlobServiceClientBuilder builder = new BlobServiceClientBuilder().httpClient(http);
        if (connectionString != null && !connectionString.isBlank()) {
            builder.connectionString(connectionString);
        } else {
            builder.endpoint(endpoint)
                    .credential(new DefaultAzureCredentialBuilder().build());
        }
        BlobServiceClient service = builder.buildClient();
        this.container = service.getBlobContainerClient(containerName);
    }

    @Override
    public void put(String key, byte[] body) throws IOException {
        try {
            // Overwrite allowed: keys are derived from positions this set already claimed, so a
            // collision would be a bug rather than contention.
            container.getBlobClient(key).upload(BinaryData.fromBytes(body), true);
        } catch (RuntimeException e) {
            throw new IOException("upload " + key + " failed", e);
        }
    }

    @Override
    public byte[] get(String key) throws IOException {
        try {
            BlobClient blob = container.getBlobClient(key);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            blob.downloadStream(out);
            return out.toByteArray();
        } catch (RuntimeException e) {
            throw new IOException("download " + key + " failed", e);
        }
    }

    @Override
    public byte[] getRange(String key, long offset, int length) throws IOException {
        try (java.io.InputStream in = container.getBlobClient(key)
                .openInputStream(new BlobInputStreamOptions()
                        .setRange(new BlobRange(offset, (long) length)))) {
            return in.readAllBytes();
        } catch (RuntimeException e) {
            throw new IOException("ranged download " + key + " failed", e);
        }
    }

    @Override
    public List<String> list(String prefix) throws IOException {
        List<String> keys = new ArrayList<>();
        try {
            ListBlobsOptions options = new ListBlobsOptions().setPrefix(prefix);
            for (BlobItem item : container.listBlobs(options, null)) {
                keys.add(item.getName());
            }
        } catch (RuntimeException e) {
            throw new IOException("listing " + prefix + " failed", e);
        }
        keys.sort(null);
        return keys;
    }

    @Override
    public void delete(String key) throws IOException {
        try {
            container.getBlobClient(key).deleteIfExists();
        } catch (RuntimeException e) {
            throw new IOException("delete " + key + " failed", e);
        }
    }

    @Override
    public void close() {
        // The service client holds an HTTP pool that the SDK closes with the JVM; there is no
        // explicit close on BlobContainerClient.
    }
}
