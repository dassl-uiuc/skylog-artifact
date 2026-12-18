package org.dassl.skylog.corfu.layout;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Stores layouts as immutable, epoch-keyed znodes in ZooKeeper.
 *
 * <p>Structurally the same pattern SkyLog already uses for its offset-keyed configuration nodes
 * under {@code /streams/<id>/configurations/<offset>}, and it reuses the same ZooKeeper ensemble.
 *
 * <p>Two properties matter:
 *
 * <ul>
 *   <li><b>Immutability.</b> A layout is created, never updated. History is therefore auditable,
 *       and a client that has read epoch N can never see it change underneath.</li>
 *   <li><b>Atomic exclusivity.</b> Installing is a {@code create()}, which fails if the node
 *       exists, so two reconfigurers racing to install the same epoch cannot both win. This is
 *       what stands in for consensus on membership -- exactly Corfu's split between a
 *       data plane with no consensus and an auxiliary service that has it.</li>
 * </ul>
 *
 * <p>Epoch numbers are zero-padded so that lexicographic child order matches numeric order and
 * "the current layout" is simply the last child.
 */
public class LayoutStore implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(LayoutStore.class);

    private static final String ROOT = "/corfu/streams";
    /** Wide enough for Long.MAX_VALUE, so padding never truncates. */
    private static final String EPOCH_FORMAT = "%019d";

    private final CuratorFramework curator;
    private final boolean ownsCurator;
    private final String layoutsPath;

    public LayoutStore(String zkConnect, String streamId, int shardId) {
        this(newCurator(zkConnect), true, streamId, shardId);
    }

    public LayoutStore(CuratorFramework curator, String streamId, int shardId) {
        this(curator, false, streamId, shardId);
    }

    private LayoutStore(CuratorFramework curator, boolean ownsCurator,
                        String streamId, int shardId) {
        this.curator = curator;
        this.ownsCurator = ownsCurator;
        this.layoutsPath = ROOT + "/" + streamId + "/" + shardId + "/layouts";
        if (ownsCurator) {
            curator.start();
            try {
                curator.blockUntilConnected();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted connecting to ZooKeeper", e);
            }
        }
    }

    private static CuratorFramework newCurator(String zkConnect) {
        return CuratorFrameworkFactory.newClient(
                zkConnect, 10000, 1000, new ExponentialBackoffRetry(1000, 3));
    }

    public String layoutsPath() {
        return layoutsPath;
    }

    public CuratorFramework curator() {
        return curator;
    }

    /**
     * Creates the layout node for its epoch.
     *
     * @throws org.apache.zookeeper.KeeperException.NodeExistsException if that epoch is already
     *         installed -- the caller lost a reconfiguration race and must re-read and retry
     */
    public void install(Layout layout) throws Exception {
        String path = layoutsPath + "/" + String.format(EPOCH_FORMAT, layout.epoch());
        curator.create()
                .creatingParentsIfNeeded()
                .withMode(CreateMode.PERSISTENT)
                .forPath(path, LayoutCodec.encode(layout));
        LOGGER.info("installed layout epoch {} at {}", layout.epoch(), path);
    }

    /** @return the highest installed epoch's layout, or null if the stream has none yet. */
    public Layout readCurrent() throws Exception {
        List<Long> epochs = epochs();
        if (epochs.isEmpty()) {
            return null;
        }
        return read(epochs.get(epochs.size() - 1));
    }

    public Layout read(long epoch) throws Exception {
        String path = layoutsPath + "/" + String.format(EPOCH_FORMAT, epoch);
        return LayoutCodec.decode(curator.getData().forPath(path));
    }

    /**
     * Waits until a layout exists that contains {@code setName}.
     *
     * <p>Lets the nodes of a set be started <i>before</i> the dup that admits them, which is the
     * only workable ordering on a cluster: the servers have to be running and their ports bound
     * before the reconfiguration can seal and hand them traffic.
     *
     * @return the first layout containing the set
     */
    public Layout awaitSetPresent(String setName, long timeoutMs) throws Exception {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            Layout layout = readCurrent();
            if (layout != null && layout.byName(setName) != null) {
                return layout;
            }
            Thread.sleep(250);
        }
        throw new IllegalStateException("no layout containing set " + setName
                + " appeared at " + layoutsPath + " within " + timeoutMs + "ms");
    }

    /** Installed epochs in ascending order. */
    public List<Long> epochs() throws Exception {
        if (curator.checkExists().forPath(layoutsPath) == null) {
            return Collections.emptyList();
        }
        List<Long> epochs = new ArrayList<>();
        for (String child : curator.getChildren().forPath(layoutsPath)) {
            try {
                epochs.add(Long.parseLong(child.trim()));
            } catch (NumberFormatException e) {
                LOGGER.warn("ignoring non-numeric layout node {}", child);
            }
        }
        Collections.sort(epochs);
        return epochs;
    }

    @Override
    public void close() {
        if (ownsCurator) {
            curator.close();
        }
    }
}
