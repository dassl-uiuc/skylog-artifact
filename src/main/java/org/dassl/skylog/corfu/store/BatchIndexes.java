package org.dassl.skylog.corfu.store;

import org.dassl.skylog.corfu.CorfuConfig;

/**
 * Builds the batch index a server commits to before acknowledging an append.
 *
 * <p>An empty {@code corfu.index.jdbc.url} selects the in-memory one, which is the pre-existing
 * behaviour: fine for a benchmark starting from an empty bucket, and no help to a restarted
 * server. Supplying a URL makes the metadata durable and moves a synchronous database write onto
 * the append path -- deliberately, because that is the cost Inkless pays for the same guarantee.
 */
public final class BatchIndexes {

    private BatchIndexes() {}

    public static BatchIndex create(String streamId, int shardId) {
        String url = CorfuConfig.batchIndexUrl();
        if (url == null || url.isBlank()) {
            return new InMemoryBatchIndex();
        }
        return new PostgresBatchIndex(url, CorfuConfig.batchIndexUser(),
                CorfuConfig.batchIndexPassword(), streamId, shardId,
                CorfuConfig.batchIndexPoolSize());
    }
}
