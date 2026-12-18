package org.dassl.skylog.corfu.layout;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads layouts from ZooKeeper on demand.
 *
 * <p>Refreshes are coalesced within a short window. During a reconfiguration every producer
 * thread is rejected at once and would otherwise stampede the ensemble -- which spans three
 * regions here, so each read is a cross-region round trip. One read serves all of them, and the
 * epoch check on the next attempt is what actually gates correctness.
 */
public class ZkLayoutSource implements LayoutSource {

    private static final Logger LOGGER = LoggerFactory.getLogger(ZkLayoutSource.class);

    private static final long COALESCE_WINDOW_MS = 50;

    private final LayoutStore store;
    private final boolean ownsStore;

    private volatile Layout cached;
    private volatile long lastReadAt;

    public ZkLayoutSource(String zkConnect, String streamId, int shardId) {
        this(new LayoutStore(zkConnect, streamId, shardId), true);
    }

    public ZkLayoutSource(LayoutStore store, boolean ownsStore) {
        this.store = store;
        this.ownsStore = ownsStore;
        Layout initial = readOrNull();
        if (initial == null) {
            throw new IllegalStateException(
                    "no Corfu layout installed at " + store.layoutsPath()
                            + " -- create the stream before starting clients");
        }
        this.cached = initial;
        this.lastReadAt = System.currentTimeMillis();
        LOGGER.info("loaded {}", initial);
    }

    @Override
    public Layout current() {
        return cached;
    }

    @Override
    public synchronized Layout refresh() {
        long now = System.currentTimeMillis();
        if (now - lastReadAt < COALESCE_WINDOW_MS) {
            return cached;   // another thread just read; its answer is as good as ours would be
        }
        Layout fresh = readOrNull();
        lastReadAt = now;
        if (fresh != null && fresh.epoch() > cached.epoch()) {
            LOGGER.info("layout advanced from epoch {} to {}", cached.epoch(), fresh.epoch());
            cached = fresh;
        }
        return cached;
    }

    private Layout readOrNull() {
        try {
            return store.readCurrent();
        } catch (Exception e) {
            // Keep serving the layout we have. A stale layout produces a retryable rejection,
            // whereas throwing here would surface as a failed append.
            LOGGER.warn("failed to read layout from {}", store.layoutsPath(), e);
            return null;
        }
    }

    @Override
    public void close() {
        if (ownsStore) {
            store.close();
        }
    }
}
