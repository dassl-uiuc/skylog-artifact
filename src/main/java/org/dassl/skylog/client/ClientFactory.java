package org.dassl.skylog.client;

import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.ZkLayoutSource;

/**
 * Chooses the log implementation the benchmark drives.
 *
 * <p>Selection rides on the existing {@code --mode} argument rather than a new flag:
 * {@code run_sync_producer} and {@code start_skylog_consumer} in {@code scripts/common.sh}
 * already thread {@code --mode $mode} through to both demo mains, so {@code --mode corfu}
 * needs no changes to the harness at all. SkyLog's own modes ({@code order}, {@code data})
 * keep their meaning; Corfu has no such distinction.
 *
 * <p>A plain branch, deliberately, rather than the {@code Class.forName} + registry pattern
 * used by {@link LogAppender}/{@link LogReader}: that pattern depends on static initialisers
 * surviving the shade plugin and fails with an opaque "Unknown log appender type" when they
 * do not.
 */
public final class ClientFactory {

    public static final String MODE_CORFU = "corfu";

    private ClientFactory() {}

    public static boolean isCorfu(String mode) {
        return MODE_CORFU.equalsIgnoreCase(mode);
    }

    /**
     * @param connect  ZooKeeper connect string -- SkyLog's configuration epochs, or
     *                 Corfu's layout store. Comes from {@code -z/--zookeeper} either way.
     */
    public static ClientAppender appender(String streamId, int shardId, String connect,
                                          String clientId, String mode) {
        if (isCorfu(mode)) {
            return new CorfuAppender(streamId, shardId,
                    new ZkLayoutSource(connect, streamId, shardId), clientId);
        }
        return new SkyLogAppender(streamId, shardId, connect, clientId, mode);
    }

    /**
     * @param cloud  which replica set this reader is local to ({@code cloud1} / {@code cloud3}).
     *               The harness pins each consumer to its own region, so this also decides
     *               whether reads are local or cross-WAN.
     */
    public static ClientReader reader(String streamId, int shardId, String connect, String cloud,
                                      long offset, String mode, String group) {
        if (isCorfu(mode)) {
            return new CorfuReader(streamId, shardId,
                    new ZkLayoutSource(connect, streamId, shardId), cloud, offset);
        }
        return new SkyLogReader(streamId, shardId, connect, cloud, offset, mode, group);
    }
}
