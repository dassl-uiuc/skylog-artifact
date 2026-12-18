package org.dassl.skylog.corfu.store;

import org.dassl.skylog.corfu.CorfuConfig;

/**
 * Builds the object store a server keeps its bytes in, from node-local configuration.
 *
 * <p>Which cloud a set uses is a static, node-local fact -- the same kind of thing as its data
 * directory under the Raft engine -- so it comes from the properties file rather than from the
 * layout. The layout says what a set's <i>role</i> is; it does not say where its bucket lives.
 *
 * <p>No credential appears in that file. Both SDKs take identity from the ambient chain, which on
 * the deployment means an EC2 instance profile and an Azure managed identity.
 */
public final class ObjectStores {

    private ObjectStores() {}

    /**
     * @param type {@code s3}, {@code azure}, or {@code memory} for a credential-free smoke run
     */
    public static ObjectStore create(String type) {
        String kind = type == null ? "memory" : type.trim().toLowerCase();
        switch (kind) {
            case "s3":
                return new S3ObjectStore(
                        require(CorfuConfig.storeBucket(), "corfu.store.bucket"),
                        require(CorfuConfig.storeRegion(), "corfu.store.region"),
                        CorfuConfig.storeEndpoint(),
                        CorfuConfig.storeMaxConnections(),
                        CorfuConfig.storeTimeoutMs());
            case "azure":
                // Required, unlike S3 where the SDK derives the endpoint from the region. Checked
                // here because the Blob builder's own complaint -- "endpoint url is malformed",
                // wrapping a NullPointerException -- does not name the setting, and the server
                // dies before it listens, so the only symptom upstream is appends failing at the
                // mirror hop with nothing to say why.
                return new AzureBlobObjectStore(
                        require(CorfuConfig.storeEndpoint(), "corfu.store.endpoint"),
                        require(CorfuConfig.storeBucket(), "corfu.store.bucket"),
                        CorfuConfig.azureConnectionString(),
                        CorfuConfig.storeTimeoutMs());
            case "memory":
                return new InMemoryObjectStore();
            default:
                throw new IllegalArgumentException(
                        "unknown object store type '" + type + "'; expected s3, azure or memory");
        }
    }

    private static String require(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required for this store type");
        }
        return value;
    }
}
