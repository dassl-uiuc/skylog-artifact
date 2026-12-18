package org.dassl.skylog.broker;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.zookeeper.*;
import org.dassl.skylog.PropertiesUtils;
import org.dassl.skylog.SkyLogOrderInfo;
import org.dassl.skylog.SkyLogRecord;
import org.dassl.skylog.client.LogAppender;
import org.dassl.skylog.client.LogReader;
import org.dassl.skylog.client.SkyLogMoveHelper;
import org.dassl.skylog.client.SkyLogReader;
import org.dassl.skylog.utils.ZooKeeperPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.DumperOptions;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nonnull;

public class SkyLogAdmin {
    static Logger LOGGER = LoggerFactory.getLogger(SkyLogAdmin.class);

    private Map<String, LogAdmin> logAdmins;
    private ZooKeeper zooKeeper;
    private Map<String, Properties> cloudPropsLib;
    private Yaml yaml;
    private Map<String, Long> currentGlobalOffset;
    private Map<String, Set<String>> currentClouds;
    private final long ZK_SESSION_TIMEOUT_S = 10L;
    /**
     * How long an admin operation waits for appender acknowledgements. An appender that never
     * answers is dropped when its ZooKeeper session (ZK_SESSION_TIMEOUT_S) expires, so the wait
     * must outlast that expiry: waiting exactly the session timeout raced with it, and a brief
     * hiccup of the admin's own ZooKeeper connection was enough to fail the seal.
     */
    private final long APPENDER_RESPONSE_TIMEOUT_S = ZK_SESSION_TIMEOUT_S + 10L;

    static {
        try {
            Class.forName("org.dassl.skylog.broker.KafkaAdmin");
            Class.forName("org.dassl.skylog.client.KafkaAppender");
            Class.forName("org.dassl.skylog.client.KafkaReader");
        } catch (ClassNotFoundException e) {
            LOGGER.error("SkyLogAdmin class not found", e);
        }
    }

    public SkyLogAdmin() {
        this(PropertiesUtils.fromResource("clouds_admin.yml"));
    }

    public SkyLogAdmin(Map<String, Properties> props) {
        initWithProps(props);
    }

    private void initWithProps(Map<String, Properties> props) {
        this.logAdmins = new HashMap<>();
        this.cloudPropsLib = props;
        this.currentGlobalOffset = new HashMap<>();
        this.currentClouds = new HashMap<>();
        DumperOptions options = new DumperOptions();
        options.setDefaultFlowStyle(DumperOptions.FlowStyle.BLOCK);
        this.yaml = new Yaml(options);

        props.forEach((cloudName, prop) -> {
            if (cloudName.equals("other")) { return; }
            String logType = (String) prop.get("log_type");
            logAdmins.put(cloudName, LogAdmin.createAdmin(logType, prop));
            LOGGER.info("Created log admin for {}", cloudName);
        });

        if (props.containsKey("other")) {
            String zookeeperConnect = props.get("other").getProperty("zookeeper.connect");
            if (zookeeperConnect != null) {
                initializeZooKeeper(zookeeperConnect);
            } else {
                LOGGER.error("ZooKeeper connect string not found in 'other' properties");
            }
        } else {
            LOGGER.error("'other' properties not found, cannot initialize ZooKeeper");
        }

        // A restarted controller first recovers what it knew, then finishes whatever it was doing.
        rebuildStateFromZooKeeper();
        resumeIncompleteReconfigurations();
    }

    private void initializeZooKeeper(String zookeeperConnect) {
        try {
            CountDownLatch connectedSignal = new CountDownLatch(1);
            
            zooKeeper = new ZooKeeper(zookeeperConnect, 5000, new Watcher() {
                @Override
                public void process(WatchedEvent event) {
                    if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                        connectedSignal.countDown();
                    }
                }
            });

            connectedSignal.await();
            createZooKeeperNode(ZooKeeperPaths.getStreamsRoot());
            LOGGER.info("ZooKeeper client initialized and /streams node created");
        } catch (IOException | InterruptedException | KeeperException e) {
            LOGGER.error("Failed to initialize ZooKeeper client", e);
        }
    }

    private void createZooKeeperNode(String nodePath, byte[] data) throws KeeperException, InterruptedException {
        try {
            if (zooKeeper.exists(nodePath, false) == null) {
                zooKeeper.create(nodePath, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
                LOGGER.info("Created {} node in ZooKeeper", nodePath);
            } else {
                LOGGER.info("{} node already exists in ZooKeeper", nodePath);
            }
        } catch (KeeperException e) {
            LOGGER.error("Error while creating {} node", nodePath, e);
        }
    }

    private void createZooKeeperNode(String nodePath) throws KeeperException, InterruptedException {
        createZooKeeperNode(nodePath, new byte[0]);
    }
        
    // Diskless topics are a broker extension: vanilla Kafka rejects "diskless.enable" outright with
    // InvalidConfigurationException, which fails the whole createStream. One switch instead of
    // hardcoded literals, off unless asked for: -Dskylog.diskless=true.
    public static final boolean DISKLESS = Boolean.getBoolean("skylog.diskless");

    public Boolean createStream(String cloud, String streamId, int shards, short replications, boolean createZk, boolean diskless) {
        LOGGER.info("Creating stream {} on cloud {} with {} shards and {} replications", streamId, cloud, shards, replications);
        Boolean result = logAdmins.get(cloud).createStream(streamId, shards, replications, diskless);
        if (result && zooKeeper != null) {
            try {
                if (createZk) {
                    createZooKeeperNode(ZooKeeperPaths.getStreamPath(streamId));
                    createZooKeeperNode(ZooKeeperPaths.getStreamAppendersPath(streamId));
                    createZooKeeperNode(ZooKeeperPaths.getStreamConfigurationsPath(streamId));
                    installInitialCloudConfiguration(streamId, cloud);
                }

                currentGlobalOffset.put(streamId, 0L);
            } catch (KeeperException | InterruptedException e) {
                LOGGER.error("Failed to create ZooKeeper nodes for stream {}", streamId, e);
            }
        }
        return result;
    }

    private long convertToGlobalOffset(String streamId, long localOffset) {
        return localOffset;  // global offsets coincide with the local offsets here
    }

    public Set<String> listStreams(String cloud) {
        return logAdmins.get(cloud).getStreams();
    }

    public Boolean dupStream(String srcCloud, String dstCloud, String streamId, int shardId, boolean startReplicator) {
        return dupStream(srcCloud, dstCloud, streamId, shardId, startReplicator, 0, false);
    }

    public Boolean dupStream(String srcCloud, String dstCloud, String streamId, int shardId, boolean startReplicator, int orderBatchSize) {
        return dupStream(srcCloud, dstCloud, streamId, shardId, startReplicator, orderBatchSize, false);
    }

    /**
     * DUP reconfiguration. {@code orderBatchSize > 0} is forwarded to the OrderReplicator as -b.
     * {@code fail} injects a controller failure right after all appenders ACKed (Fig 13a).
     */
    public Boolean dupStream(String srcCloud, String dstCloud, String streamId, int shardId, boolean startReplicator,
                             int orderBatchSize, boolean fail) {
        return runDup(srcCloud, dstCloud, streamId, shardId, startReplicator, orderBatchSize, null, -1L, fail);
    }

    /**
     * Runs (or resumes) a DUP. Every step is idempotent or guarded by the persisted progress in
     * /streams/<id>/reconfig, so a controller that dies anywhere in here can pick the operation up
     * again on restart (see {@link #resumeIncompleteReconfigurations()}).
     *
     * @param from       null for a fresh operation, else the progress recorded before the failure
     * @param savedOffset offset of the D record when {@code from >= D_APPENDED}
     */
    private Boolean runDup(String srcCloud, String dstCloud, String streamId, int shardId, boolean startReplicator,
                           int orderBatchSize, ReconfigProgress from, long savedOffset, boolean fail) {
        long startTime = System.currentTimeMillis();
        Map<String, Long> latencyMap = new LinkedHashMap<>();
        final boolean resuming = from != null;
        final int done = resuming ? from.ordinal() : -1;  // highest completed progress step
        DupRecord rec = new DupRecord(srcCloud, dstCloud, shardId, startReplicator, orderBatchSize);

        if (resuming) {
            LOGGER.info("Resuming DUP operation for stream {} from progress: {}", streamId, from);
        } else {
            persistReconfig(streamId, rec, ReconfigProgress.STARTED, -1L, PersistMode.CREATE_ASYNC);
        }

        if (done >= ReconfigProgress.PROPS_WRITTEN.ordinal()) {
            // Streams are created before the props are written, so they exist by now.
            LOGGER.info("Skipping stream creation (already exists)");
        } else {
            if (!createStream(dstCloud, streamId, 1, (short) 3, false, DISKLESS)) {  // no need to create zk node for duped stream because it already has one
                LOGGER.error("Failed to create dup stream {} on cloud {}", streamId, dstCloud);
                return false;
            }

            long streamCreatedTime = System.currentTimeMillis() - startTime;
            latencyMap.put("stream_creation", streamCreatedTime);

            if (!createStream(dstCloud, SkyLogReader.getOrderStreamId(streamId), 1, (short) 3, false, false)) {  // no need to create zk node for order stream
                LOGGER.error("Failed to create order stream for {} on cloud {}", streamId, dstCloud);
                return false;
            }

            long orderStreamCreatedTime = System.currentTimeMillis() - startTime;
            latencyMap.put("order_stream_creation", orderStreamCreatedTime);
        }

        if (zooKeeper != null) {
            try {
                List<String> appenders = getAppendersList(streamId);
                LOGGER.info("DUP: Found {} appenders for stream {}: {}", appenders.size(), streamId, appenders);
                long appendersFoundTime = System.currentTimeMillis() - startTime;
                latencyMap.put("appenders_found", appendersFoundTime);

                if (done >= ReconfigProgress.PROPS_WRITTEN.ordinal()) {
                    LOGGER.info("Skipping property write for {} (progress={})", streamId, from);
                } else {
                    writeCloudPropsToZooKeeper(streamId, srcCloud, dstCloud, AdminOp.DUP);
                    persistReconfig(streamId, rec, ReconfigProgress.PROPS_WRITTEN, -1L, PersistMode.ASYNC);
                }

                long propSendTime = System.currentTimeMillis() - startTime;
                latencyMap.put("properties_sent", propSendTime);

                if (!appenders.isEmpty()) {
                   if (!waitForAppenderResponses(streamId, appenders, AdminOp.DUP)) {
                       LOGGER.error("Failed to get all appender responses for DUP on stream {}", streamId);
                       return false;
                   }
                }

                long responseGetTime = System.currentTimeMillis() - startTime;
                latencyMap.put("appender_responses", responseGetTime);

                if (fail) {
                    // Make sure the PROPS_WRITTEN progress has reached ZooKeeper before dying:
                    // a synchronous call is ordered after all earlier async ones on this session.
                    zooKeeper.exists(ZooKeeperPaths.getStreamReconfigPath(streamId), false);
                    LOGGER.info("Simulating controller failure after {} ms", System.currentTimeMillis() - startTime);
                    failureAction.run();
                    return false;  // only reached when a test replaced the failure action
                }

                long offset;
                if (done >= ReconfigProgress.D_APPENDED.ordinal()) {
                    offset = savedOffset;
                    LOGGER.info("Skipping D record append for {} (already appended at offset {})", streamId, offset);
                } else {
                    Long existing = null;
                    if (done == ReconfigProgress.D_APPENDING.ordinal()) {
                        // The controller died while appending D: it may or may not be in the log.
                        // Appending a second one would make readers stall on an orphan D.
                        existing = findAppendedDRecord(srcCloud, streamId);
                    }
                    if (existing != null) {
                        offset = existing;
                        LOGGER.info("Found type D sync record already appended to {} stream {} at offset {}, not re-appending",
                            srcCloud, streamId, offset);
                    } else {
                        // Synchronous: on resume, D_APPENDING is what tells us to look for an existing D.
                        persistReconfig(streamId, rec, ReconfigProgress.D_APPENDING, -1L, PersistMode.SYNC);
                        offset = appendSpecialSyncRecord(srcCloud, streamId, SkyLogRecord.Type.D);
                        LOGGER.info("Appended type D sync record to {} stream {} at offset {}", srcCloud, streamId, offset);
                    }
                    persistReconfig(streamId, rec, ReconfigProgress.D_APPENDED, offset, PersistMode.ASYNC);
                }

                long recordDAppendedTime = System.currentTimeMillis() - startTime;
                latencyMap.put("record_d_appended", recordDAppendedTime);

                if (startReplicator) {
                    if (done >= ReconfigProgress.REPLICATOR_STARTED.ordinal()) {
                        LOGGER.info("Skipping order replicator start for {} (progress={})", streamId, from);
                    } else {
                        // Start order replicator
                        Properties srcCloudProps = cloudPropsLib.get(srcCloud);
                        if (srcCloudProps.containsKey("replicator_address")) {
                            String replicatorAddress = srcCloudProps.getProperty("replicator_address");
                            startOrderReplicatorOn(replicatorAddress, srcCloud, dstCloud, streamId, offset, orderBatchSize);
                        }
                        persistReconfig(streamId, rec, ReconfigProgress.REPLICATOR_STARTED, offset, PersistMode.ASYNC);
                    }

                    long replicatorStartedTime = System.currentTimeMillis() - startTime;
                    latencyMap.put("order_replicator_started", replicatorStartedTime);
                }

                // Install duped cloud configuration to ZooKeeper
                installDupedCloudConfiguration(streamId, convertToGlobalOffset(streamId, offset), dstCloud, srcCloud);

                long configInstalledTime = System.currentTimeMillis() - startTime;
                latencyMap.put("configuration_installed", configInstalledTime);
                LOGGER.info("Installed duped cloud configuration for stream {} at offset {}", streamId, offset);

                // The configuration is the commit point; the marker is no longer needed.
                deleteReconfig(streamId);

                LOGGER.info("[TIME] Dup operation latencies: {}", latencyMap);
            } catch (SimulatedControllerFailure e) {
                throw e;
            } catch (Exception e) {
                LOGGER.error("Error during getting response from appenders for stream {}", streamId, e);
            }
        }

        return true;
    }

    // ---------------------------------------------------------------------------------------------
    // Reconfiguration progress persistence and controller-failure resume (Fig 13a)
    // ---------------------------------------------------------------------------------------------

    /** Progress of a DUP reconfiguration, in order. Each value means "this step has completed". */
    public enum ReconfigProgress { STARTED, PROPS_WRITTEN, D_APPENDING, D_APPENDED, REPLICATOR_STARTED }

    /** Thrown by test failure actions to abort a DUP the way a crash would, without exiting the JVM. */
    public static class SimulatedControllerFailure extends RuntimeException {
        public SimulatedControllerFailure() { super("simulated controller failure"); }
    }

    /** What happens on an injected failure. Real deployments exit the process; tests replace it. */
    volatile Runnable failureAction = SkyLogAdmin::exitProcess;

    private static void exitProcess() {
        // System.exit runs the Spring shutdown hook (closes ZK, logs "SkyLogAdmin closed"); the
        // watchdog makes sure the process is gone even if a hook blocks on this request thread.
        Thread watchdog = new Thread(() -> {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException ignored) {
            }
            Runtime.getRuntime().halt(1);
        }, "controller-failure-watchdog");
        watchdog.setDaemon(true);
        watchdog.start();
        System.exit(1);
    }

    private static final class DupRecord {
        final String srcCloud;
        final String dstCloud;
        final int shardId;
        final boolean startReplicator;
        final int orderBatchSize;

        DupRecord(String srcCloud, String dstCloud, int shardId, boolean startReplicator, int orderBatchSize) {
            this.srcCloud = srcCloud;
            this.dstCloud = dstCloud;
            this.shardId = shardId;
            this.startReplicator = startReplicator;
            this.orderBatchSize = orderBatchSize;
        }
    }

    private enum PersistMode { CREATE_ASYNC, ASYNC, SYNC }

    private void persistReconfig(String streamId, DupRecord rec, ReconfigProgress progress, long offset, PersistMode mode) {
        if (zooKeeper == null) {
            return;
        }
        Map<String, Object> data = new LinkedHashMap<>();
        data.put("operation", AdminOp.DUP.toString());
        data.put("srcCloud", rec.srcCloud);
        data.put("dstCloud", rec.dstCloud);
        data.put("shardId", rec.shardId);
        data.put("startReplicator", rec.startReplicator);
        data.put("orderBatchSize", rec.orderBatchSize);
        data.put("progress", progress.toString());
        data.put("offset", offset);
        byte[] bytes = yaml.dump(data).getBytes();
        String path = ZooKeeperPaths.getStreamReconfigPath(streamId);
        // Every write carries the whole record, so a stale marker left by an earlier operation is
        // fully overwritten by the first setData even if the create below finds it in place.
        switch (mode) {
            case CREATE_ASYNC:
                zooKeeper.create(path, bytes, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT,
                    (rc, p, ctx, name) -> {
                        if (rc == KeeperException.Code.NODEEXISTS.intValue()) {
                            LOGGER.warn("Stale reconfiguration marker {} found; it will be overwritten", p);
                        } else if (rc != KeeperException.Code.OK.intValue()) {
                            LOGGER.error("Failed to record reconfiguration progress {} at {}: {}", progress, p,
                                KeeperException.Code.get(rc));
                        }
                    }, null);
                break;
            case ASYNC:
                zooKeeper.setData(path, bytes, -1, (rc, p, ctx, stat) -> {
                    if (rc != KeeperException.Code.OK.intValue()) {
                        LOGGER.error("Failed to record reconfiguration progress {} at {}: {}", progress, p,
                            KeeperException.Code.get(rc));
                    }
                }, null);
                break;
            case SYNC:
                try {
                    zooKeeper.setData(path, bytes, -1);
                } catch (KeeperException.NoNodeException e) {
                    try {
                        zooKeeper.create(path, bytes, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
                    } catch (KeeperException | InterruptedException e2) {
                        LOGGER.error("Failed to record reconfiguration progress {} at {}", progress, path, e2);
                    }
                } catch (KeeperException | InterruptedException e) {
                    LOGGER.error("Failed to record reconfiguration progress {} at {}", progress, path, e);
                }
                break;
        }
        LOGGER.debug("Reconfiguration progress for stream {}: {}", streamId, progress);
    }

    private void deleteReconfig(String streamId) {
        if (zooKeeper == null) {
            return;
        }
        zooKeeper.delete(ZooKeeperPaths.getStreamReconfigPath(streamId), -1, (rc, p, ctx) -> {
            if (rc != KeeperException.Code.OK.intValue() && rc != KeeperException.Code.NONODE.intValue()) {
                LOGGER.warn("Failed to delete reconfiguration marker {}: {}", p, KeeperException.Code.get(rc));
            }
        }, null);
    }

    /** Highest-offset installed configuration of a stream (offset, parsed YAML), or null. */
    private Map.Entry<Long, Map<String, Object>> getLatestInstalledConfiguration(String streamId)
            throws KeeperException, InterruptedException {
        String configPath = ZooKeeperPaths.getStreamConfigurationsPath(streamId);
        List<String> children;
        try {
            children = zooKeeper.getChildren(configPath, false);
        } catch (KeeperException.NoNodeException e) {
            return null;
        }
        Long latest = null;
        for (String child : children) {
            try {
                long off = Long.parseLong(child);
                if (latest == null || off > latest) {
                    latest = off;
                }
            } catch (NumberFormatException ignored) {
            }
        }
        if (latest == null) {
            return null;
        }
        byte[] data = zooKeeper.getData(ZooKeeperPaths.getConfigurationPath(streamId, latest), false, null);
        @SuppressWarnings("unchecked")
        Map<String, Object> config = data == null || data.length == 0
            ? new HashMap<>() : (Map<String, Object>) new Yaml().load(new String(data));
        return new AbstractMap.SimpleEntry<>(latest, config == null ? new HashMap<>() : config);
    }

    private static Set<String> cloudsOf(Map<String, Object> config) {
        Set<String> clouds = new HashSet<>();
        for (Map.Entry<String, Object> e : config.entrySet()) {
            if (e.getValue() instanceof Map && ((Map<?, ?>) e.getValue()).containsKey("properties")) {
                clouds.add(e.getKey());
            }
        }
        return clouds;
    }

    /**
     * Rebuilds the in-memory per-stream state (current clouds, global offset) from the installed
     * configurations, so a restarted controller can keep reconfiguring existing streams.
     */
    void rebuildStateFromZooKeeper() {
        if (zooKeeper == null) {
            return;
        }
        try {
            List<String> streams = zooKeeper.getChildren(ZooKeeperPaths.getStreamsRoot(), false);
            int rebuilt = 0;
            for (String streamId : streams) {
                Map.Entry<Long, Map<String, Object>> latest = getLatestInstalledConfiguration(streamId);
                if (latest == null) {
                    continue;
                }
                currentClouds.put(streamId, cloudsOf(latest.getValue()));
                Object g = latest.getValue().get("offsetToGlobalIdx");
                currentGlobalOffset.put(streamId, g instanceof Number ? ((Number) g).longValue() : 0L);
                rebuilt++;
            }
            LOGGER.info("Rebuilt state for {} stream(s) from ZooKeeper", rebuilt);
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to rebuild state from ZooKeeper", e);
        }
    }

    /** Clouds currently holding the stream, as this controller knows them (for tests). */
    Set<String> currentCloudsOf(String streamId) {
        Set<String> clouds = currentClouds.get(streamId);
        return clouds == null ? null : new HashSet<>(clouds);
    }

    /** Resumes every reconfiguration whose marker survived a controller failure. */
    void resumeIncompleteReconfigurations() {
        if (zooKeeper == null) {
            return;
        }
        List<String> streams;
        try {
            streams = zooKeeper.getChildren(ZooKeeperPaths.getStreamsRoot(), false);
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to list streams for reconfiguration resume", e);
            return;
        }
        for (String streamId : streams) {
            try {
                resumeReconfiguration(streamId);
            } catch (SimulatedControllerFailure e) {
                throw e;
            } catch (Exception e) {
                LOGGER.error("Failed to resume reconfiguration for stream {}", streamId, e);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void resumeReconfiguration(String streamId) throws Exception {
        String reconfigPath = ZooKeeperPaths.getStreamReconfigPath(streamId);
        byte[] markerData;
        try {
            markerData = zooKeeper.getData(reconfigPath, false, null);
        } catch (KeeperException.NoNodeException e) {
            return;  // nothing in flight
        }
        Map<String, Object> marker = markerData == null || markerData.length == 0
            ? null : (Map<String, Object>) new Yaml().load(new String(markerData));
        if (marker == null || !AdminOp.DUP.toString().equals(String.valueOf(marker.get("operation")))) {
            LOGGER.warn("Unsupported reconfiguration marker for stream {}: {}; removing it", streamId, marker);
            deleteReconfig(streamId);
            return;
        }

        String srcCloud = String.valueOf(marker.get("srcCloud"));
        String dstCloud = String.valueOf(marker.get("dstCloud"));
        int shardId = marker.get("shardId") instanceof Number ? ((Number) marker.get("shardId")).intValue() : 0;
        boolean startReplicator = Boolean.parseBoolean(String.valueOf(marker.get("startReplicator")));
        int orderBatchSize = marker.get("orderBatchSize") instanceof Number ? ((Number) marker.get("orderBatchSize")).intValue() : 0;
        long offset = marker.get("offset") instanceof Number ? ((Number) marker.get("offset")).longValue() : -1L;
        ReconfigProgress progress = ReconfigProgress.valueOf(String.valueOf(marker.get("progress")));

        // What the appenders were told (the proposal) versus what is installed.
        Map<String, Object> proposed = null;
        try {
            byte[] p = zooKeeper.getData(ZooKeeperPaths.getStreamAppendersPath(streamId), false, null);
            if (p != null && p.length > 0) {
                proposed = (Map<String, Object>) new Yaml().load(new String(p));
            }
        } catch (KeeperException.NoNodeException ignored) {
        }
        LOGGER.info("Proposed configuration for stream {}: {}", streamId, proposed);
        LOGGER.info("Getting latest installed configuration for stream {}", streamId);
        Map.Entry<Long, Map<String, Object>> latest = getLatestInstalledConfiguration(streamId);
        LOGGER.info("Latest installed configuration for stream {}: {}", streamId, latest == null ? null : latest.getValue());

        if (latest != null && latest.getKey() >= 0 && cloudsOf(latest.getValue()).contains(dstCloud)) {
            // Died between installing the configuration (the commit point) and removing the marker.
            LOGGER.info("Reconfiguration for stream {} was already installed at offset {}; clearing marker", streamId, latest.getKey());
            deleteReconfig(streamId);
            return;
        }

        LOGGER.info("Found incomplete reconfiguration for stream {}. Proposed config differs from latest installed config. Resuming...", streamId);
        LOGGER.info("Resuming DUP reconfiguration for stream {}: srcCloud={}, dstCloud={}", streamId, srcCloud, dstCloud);
        if (proposed != null && AdminOp.DUP.toString().equals(String.valueOf(proposed.get("operation")))
                && dstCloud.equals(String.valueOf(proposed.get("cloudName")))) {
            LOGGER.info("Proposed config is written for stream {}", streamId);
        }
        LOGGER.info("Detected reconfiguration progress for stream {}: {}", streamId, progress);

        runDup(srcCloud, dstCloud, streamId, shardId, startReplicator, orderBatchSize, progress, offset, false);
    }

    /** Offset of the last ADMIN D record appended to {@code cloud} since the latest installed configuration, or null. */
    private Long findAppendedDRecord(String cloud, String streamId) throws KeeperException, InterruptedException {
        Map.Entry<Long, Map<String, Object>> latest = getLatestInstalledConfiguration(streamId);
        long from = Math.max(0L, latest == null ? 0L : latest.getKey() + 1);
        Properties cloudProps = cloudPropsLib.get(cloud);
        LogReader<ConsumerRecord<String, byte[]>> reader =
            LogReader.createReader(cloudProps.getProperty("log_type"), streamId, 0, cloudProps);
        try {
            long tail = reader.getTail();
            LOGGER.info("Scanning {} stream {} offsets [{}, {}) for an existing type D record", cloud, streamId, from, tail);
            reader.seek(from);
            long pos = from;
            Long found = null;
            long deadline = System.currentTimeMillis() + 60_000L;
            while (pos < tail && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, byte[]> record : reader.read(1000, 0)) {
                    pos = Math.max(pos, record.offset() + 1);
                    try {
                        SkyLogRecord r = SkyLogRecord.deserialize(record.value());
                        if (r.getType() == SkyLogRecord.Type.D && "ADMIN".equals(r.getClientId())) {
                            found = record.offset();
                        }
                    } catch (Exception ignored) {
                        // not a SkyLogRecord (e.g. a data batch); cannot be the D record
                    }
                }
            }
            return found;
        } finally {
            reader.close();
        }
    }

    public Boolean moveStream(String srcCloud, String dstCloud, String streamId, int shardId) {
        long startTime = System.currentTimeMillis();
        Map<String, Long> latencyMap = new LinkedHashMap<>();
        // createZk=false: the stream's ZK nodes (keyed by stream id, not cloud) already exist, and
        // re-running installInitialCloudConfiguration would reset currentClouds to {dstCloud},
        // dropping srcCloud from the move configuration.
        if (!createStream(dstCloud, streamId, 1, (short) 3, false, DISKLESS)) {
            LOGGER.error("Failed to create move stream {} on cloud {}", streamId, dstCloud);
            return false;
        }
        
        long streamCreatedTime = System.currentTimeMillis() - startTime;
        latencyMap.put("stream_creation", streamCreatedTime);

        if (zooKeeper != null) {
            try {
                List<String> appenders = getAppendersList(streamId);
                LOGGER.info("MOVE: Found {} appenders for stream {}: {}", appenders.size(), streamId, appenders);
                
                long appendersFoundTime = System.currentTimeMillis() - startTime;
                latencyMap.put("appenders_found", appendersFoundTime);

                long offsetA = appendSpecialSyncRecord(srcCloud, streamId, SkyLogRecord.Type.A);
                long globalOffsetA = convertToGlobalOffset(streamId, offsetA);
                LOGGER.info("Appended type A sync record to {} stream {} at offset local:{} global:{}", srcCloud, streamId, offsetA, globalOffsetA);

                long recordAAppendedTime = System.currentTimeMillis() - startTime;
                latencyMap.put("record_a_appended", recordAAppendedTime);

                writeCloudPropsToZooKeeper(streamId, srcCloud, dstCloud, AdminOp.INIT_MOVE);
                
                long initMovePropsTime = System.currentTimeMillis() - startTime;
                latencyMap.put("init_move_props_sent", initMovePropsTime);

                if (!appenders.isEmpty()) {
                    if (!waitForAppenderResponses(streamId, appenders, AdminOp.INIT_MOVE)) {
                        LOGGER.error("Failed to get all appender responses for INIT_MOVE on stream {}", streamId);
                        return false;
                    }
                    
                    long initMoveResponseTime = System.currentTimeMillis() - startTime;
                    latencyMap.put("init_move_responses", initMoveResponseTime);
                }

                long offsetB = appendSpecialSyncRecord(srcCloud, streamId, SkyLogRecord.Type.B);
                long globalOffsetB = convertToGlobalOffset(streamId, offsetB);
                LOGGER.info("Appended type B sync record to {} stream {} at offset local:{} global:{}", srcCloud, streamId, offsetB, globalOffsetB);

                long recordBAppendedTime = System.currentTimeMillis() - startTime;
                latencyMap.put("record_b_appended", recordBAppendedTime);

                writeCloudPropsToZooKeeper(streamId, srcCloud, dstCloud, AdminOp.MOVE);
                
                long movePropsTime = System.currentTimeMillis() - startTime;
                latencyMap.put("move_props_sent", movePropsTime);

                if (!appenders.isEmpty()) {
                    if (!waitForAppenderResponses(streamId, appenders, AdminOp.MOVE)) {
                        LOGGER.error("Failed to get all appender responses for MOVE on stream {}", streamId);
                        return false;
                    }
                    
                    long moveResponseTime = System.currentTimeMillis() - startTime;
                    latencyMap.put("move_responses", moveResponseTime);
                }

                long offsetC = appendSpecialSyncRecord(dstCloud, streamId, SkyLogRecord.Type.C);
                LOGGER.info("Appended type C sync record to {} stream {} at offset {}", dstCloud, streamId, offsetC);
                
                long recordCAppendedTime = System.currentTimeMillis() - startTime;
                latencyMap.put("record_c_appended", recordCAppendedTime);

                long globalOffsetC = convertToGlobalOffset(streamId, offsetC);

                installMovedCloudConfiguration(streamId, globalOffsetA, globalOffsetB, globalOffsetC, srcCloud, dstCloud);

                long configInstalledTime = System.currentTimeMillis() - startTime;
                latencyMap.put("configuration_installed", configInstalledTime);
                
                LOGGER.info("[TIME] Move operation latencies: {}", latencyMap);
            } catch (Exception e) {
                LOGGER.error("Error during getting response from appenders for stream {}", streamId, e);
            }
        }


        return true;
    }

    public Boolean collapseStream(String srcCloud, String dstCloud, String streamId, int shardId) {
        long startTime = System.currentTimeMillis();
        Map<String, Long> latencyMap = new LinkedHashMap<>();
        if (zooKeeper != null) {
            try {
                long offset = appendSpecialSyncRecord(dstCloud, streamId, SkyLogRecord.Type.E);
                LOGGER.info("Appended type E sync record to {} stream {} at offset {}", dstCloud, streamId, offset);
                long recordEAppendedTime = System.currentTimeMillis() - startTime;
                latencyMap.put("record_e_appended", recordEAppendedTime);

                List<String> appenders = getAppendersList(streamId);
                LOGGER.info("COLLAPSE: Found {} appenders for stream {}: {}", appenders.size(), streamId, appenders);
                long appendersFoundTime = System.currentTimeMillis() - startTime;
                latencyMap.put("appenders_found", appendersFoundTime);

                writeCloudPropsToZooKeeper(streamId, srcCloud, dstCloud, AdminOp.COLLAPSE);
                long propSendTime = System.currentTimeMillis() - startTime;
                latencyMap.put("properties_sent", propSendTime);

                if (!appenders.isEmpty()) {
                    if (!waitForAppenderResponses(streamId, appenders, AdminOp.COLLAPSE)) {
                        LOGGER.error("Failed to get all appender responses for COLLAPSE on stream {}", streamId);
                        return false;
                    }
                }
                long responseGetTime = System.currentTimeMillis() - startTime;
                latencyMap.put("appender_responses", responseGetTime);

                installCollapsedCloudConfiguration(streamId, offset, srcCloud, dstCloud);
                long configInstalledTime = System.currentTimeMillis() - startTime;
                latencyMap.put("configuration_installed", configInstalledTime);

                LOGGER.info("[TIME] Collapse operation latencies: {}", latencyMap);
                // Do not delete the collapsed stream to keep the data available for read
            } catch (Exception e) {
                LOGGER.error("Error during getting response from appenders for stream {}", streamId, e);
            }
        }

        return true;
    }

    public Boolean sealUnsealStream(String streamId, int shardId, AdminOp operation) {
        if (operation != AdminOp.SEAL && operation != AdminOp.UNSEAL) {
            LOGGER.error("Invalid operation {} for sealUnsealStream", operation);
            return false;
        }

        if (zooKeeper != null) {
            try {
                List<String> appenders = getAppendersList(streamId);
                LOGGER.info("{}: Found {} appenders for stream {}: {}", operation, appenders.size(), streamId, appenders);

                writeCloudPropsToZooKeeper(streamId, "", "", operation);

                if (!appenders.isEmpty()) {
                    if (!waitForAppenderResponses(streamId, appenders, operation)) {
                        LOGGER.error("Failed to get all appender responses for {} on stream {}", operation, streamId);
                        return false;
                    }
                }

                LOGGER.info("Stream {} {} successfully", streamId, operation);
            } catch (Exception e) {
                LOGGER.error("Error during getting response from appenders for stream {}", streamId, e);
            }
        }

        return true;
    }

    public Boolean recoverStream(String failCloud, String streamId, int shardId) {
        Pair<String, Long> globalDurable = getGlobalDurablePosition(failCloud, streamId, shardId);
        String nextMain = globalDurable.getLeft();
        long globalDurablePosition = globalDurable.getRight();

        if (zooKeeper != null) {
            try {
                writeCloudPropsToZooKeeper(streamId, failCloud, nextMain, AdminOp.RECOVER);

                installRecoveredCloudConfiguration(streamId, globalDurablePosition, nextMain, failCloud);
            } catch (Exception e) {
                LOGGER.error("Error during getting response from appenders for stream {}", streamId, e);
            }
        }

        return true;
    }

    private List<String> getAppendersList(String streamId) throws KeeperException, InterruptedException {
        String appendersPath = ZooKeeperPaths.getStreamAppendersPath(streamId);
        try {
            return zooKeeper.getChildren(appendersPath, false);
        } catch (KeeperException.NoNodeException e) {
            LOGGER.warn("No appenders found for stream {}", streamId);
            return new ArrayList<>();
        }
    }

    private void writeCloudPropsToZooKeeper(String streamId, @Nonnull String srcCloud, @Nonnull String dstCloud, AdminOp operation) throws Exception {
        Properties cloudProps = cloudPropsLib.get(dstCloud);
        if (cloudProps == null && operation != AdminOp.SEAL && operation != AdminOp.UNSEAL) {
            LOGGER.warn("No properties found for cloud {}", dstCloud);
            return;
        }

        Map<String, Object> data = new HashMap<>();
        data.put("operation", operation.toString());
        if (operation != AdminOp.SEAL && operation != AdminOp.UNSEAL) {
            data.put("cloudName", dstCloud);
            data.put("properties", cloudProps);
            data.put("fromCloud", srcCloud);
        }

        String yamlData = yaml.dump(data);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getStreamAppendersPath(streamId);
        
        zooKeeper.setData(nodePath, yamlData.getBytes(), -1);
        LOGGER.info("Written {} operation properties for cloud {} to {}", operation, dstCloud, nodePath);
    }

    private Boolean waitForAppenderResponses(String streamId, List<String> appenders, AdminOp operation) throws Exception {
        LOGGER.info("Waiting for responses from {} appenders for {} operation on stream {}", appenders.size(), operation, streamId);
        
        CountDownLatch responseLatch = new CountDownLatch(appenders.size());
        Set<String> respondedAppenders = new HashSet<>();
        Map<String, Watcher> watcherMap = new HashMap<>();
        
        // Set up watches for each appender node
        for (String appenderId : appenders) {
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, appenderId);
            
            Watcher appenderWatcher = event -> {
                if (event.getType() == Watcher.Event.EventType.NodeDataChanged ||
                    event.getType() == Watcher.Event.EventType.NodeCreated) {
                    synchronized (respondedAppenders) {
                        if (!respondedAppenders.contains(appenderId)) {
                            try {
                                byte[] data = zooKeeper.getData(appenderPath, false, null);
                                if (data != null && data.length > 0) {
                                    String response = new String(data);
                                    LOGGER.info("Received response from appender {}: {}", appenderId, response);

                                    // Check if response matches expected operation type
                                    String expectedResponsePrefix = AdminOp.getExpectedAckOp(operation) + ":";
                                    if (response.startsWith(expectedResponsePrefix)) {
                                        respondedAppenders.add(appenderId);
                                        watcherMap.remove(appenderId);
                                        responseLatch.countDown();
                                    } else {
                                        LOGGER.warn("Unexpected response from appender {}: expected {}, got {}",
                                            appenderId, expectedResponsePrefix, response);
                                    }
                                }
                            } catch (KeeperException | InterruptedException e) {
                                LOGGER.error("Error reading response from appender {}", appenderId, e);
                            }
                        }
                    }
                } else if (event.getType() == Watcher.Event.EventType.NodeDeleted) {
                    synchronized (respondedAppenders) {
                        if (!respondedAppenders.contains(appenderId)) {
                            LOGGER.warn("Appender node {} deleted (likely due to session timeout), counting as failure", appenderId);
                            respondedAppenders.add(appenderId);
                            watcherMap.remove(appenderId);
                            responseLatch.countDown();
                            appenders.remove(appenderId);
                        }
                    }
                }
            };
            
            watcherMap.put(appenderId, appenderWatcher);
            
            // Check if appender already has data, and set watch
            try {
                byte[] existingData = zooKeeper.getData(appenderPath, appenderWatcher, null);
                if (existingData != null && existingData.length > 0) {
                    synchronized (respondedAppenders) {
                        if (!respondedAppenders.contains(appenderId)) {
                            String response = new String(existingData);
                            LOGGER.info("Found existing response from appender {}: {}", appenderId, response);
                            
                            String expectedResponsePrefix = AdminOp.getExpectedAckOp(operation) + ":";
                            if (response.startsWith(expectedResponsePrefix)) {
                                respondedAppenders.add(appenderId);
                                watcherMap.remove(appenderId);
                                responseLatch.countDown();
                            } else {
                                LOGGER.warn("Unexpected existing response from appender {}: expected {}, got {}", 
                                    appenderId, expectedResponsePrefix, response);
                            }
                        }
                    }
                }
            } catch (KeeperException.NoNodeException e) {
                // Node doesn't exist yet, watch will trigger when created
                zooKeeper.exists(appenderPath, appenderWatcher);
            }
        }
        
        try {
            boolean allResponded = responseLatch.await(APPENDER_RESPONSE_TIMEOUT_S, TimeUnit.SECONDS);
            
            if (allResponded) {
                LOGGER.info("Received responses from all {} appenders for {} operation on stream {}", 
                    appenders.size(), operation, streamId);
            } else {
                LOGGER.warn("Timeout waiting for appender responses. Received responses from {}/{} appenders", 
                    respondedAppenders.size(), appenders.size());
            }

            return allResponded;
        } finally {
            // Clean up untriggered watchers
            long startCleanupTime = System.currentTimeMillis();
            for (Map.Entry<String, Watcher> entry : watcherMap.entrySet()) {
                String appenderId = entry.getKey();
                Watcher watcher = entry.getValue();
                String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, appenderId);
                try {
                    zooKeeper.removeWatches(appenderPath, watcher, Watcher.WatcherType.Data, true);
                } catch (Exception e) {
                    LOGGER.debug("Failed to remove watcher for appender {}: {}", appenderId, e.getMessage());
                }
            }
            long watcherCleanupDuration = System.currentTimeMillis() - startCleanupTime;
            LOGGER.info("Cleanup of {} untriggered watchers took {} ms", watcherMap.size(), watcherCleanupDuration);
        }
    }

    private long appendSpecialSyncRecord(String cloud, String streamId, SkyLogRecord.Type type) throws Exception {
        SkyLogRecord syncRecord = SkyLogRecord.of("ADMIN", -1L, type, new byte[0]);
        byte[] recordData = syncRecord.serialize();
        
        Properties cloudProps = cloudPropsLib.get(cloud);
        if (cloudProps == null) {
            throw new IllegalArgumentException("No properties found for cloud: " + cloud);
        }
        
        String logType = cloudProps.getProperty("log_type");
        LogAppender appender = LogAppender.createAppender(logType, streamId, 0, cloudProps);
        
        try {
            return appender.send(recordData).get();
        } finally {
            appender.close();
        }
    }

    private CompletableFuture<Long> appendSpecialAsyncRecord(String cloud, String streamId, SkyLogRecord.Type type) throws Exception {
        SkyLogRecord syncRecord = SkyLogRecord.of("ADMIN", -1L, type, new byte[0]);
        byte[] recordData = syncRecord.serialize();
        
        Properties cloudProps = cloudPropsLib.get(cloud);
        if (cloudProps == null) {
            throw new IllegalArgumentException("No properties found for cloud: " + cloud);
        }
        
        String logType = cloudProps.getProperty("log_type");
        LogAppender appender = LogAppender.createAppender(logType, streamId, 0, cloudProps);
        
        return appender.send(recordData)
            .whenComplete((offset, ex) -> {
                try {
                    appender.close();
                } catch (Exception e) {
                    LOGGER.error("Error closing appender after async send", e);
                }
            });
    }

    private long getCurrentTail(String cloud, String streamId) {
        Properties cloudProps = cloudPropsLib.get(cloud);
        if (cloudProps == null) {
            throw new IllegalArgumentException("No properties found for cloud: " + cloud);
        }

        String logType = cloudProps.getProperty("log_type");
        LogReader<org.apache.kafka.clients.consumer.ConsumerRecord<String, byte[]>> reader =
            LogReader.createReader(logType, streamId, 0, cloudProps);
        try {
            return reader.getTail();
        } catch (Exception e) {
            LOGGER.error("Failed to get tail offset for stream {} on cloud {}", streamId, cloud, e);
            return -1;
        } finally {
            reader.close();
        }
    }

    private void startOrderReplicatorOn(String address, String replicatorCloud, String dstCloud, String streamId, long offset, int orderBatchSize) {

        String orderStreamId = SkyLogReader.getOrderStreamId(streamId);

        try {
            List<String> cmd = new ArrayList<>(Arrays.asList(
                "bash", "scripts/start_order_replicator.sh",
                address,
                replicatorCloud,
                dstCloud,
                streamId,
                orderStreamId,
                String.valueOf(offset + 1)  // skip the D record
            ));
            if (orderBatchSize > 0) {
                cmd.add(String.valueOf(orderBatchSize));  // 7th arg -> OrderReplicator -b
            }
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.inheritIO();
            Process process = pb.start();
            int exitCode = process.waitFor();
            if (exitCode == 0) {
                LOGGER.info("Successfully started order replicator: address={}, cloud={}, stream={}, orderStream={}, offset={}", 
                    address, replicatorCloud, streamId, orderStreamId, offset);
            } else {
                LOGGER.error("Order replicator script failed with exit code {}", exitCode);
                throw new RuntimeException("Failed to start order replicator, exit code: " + exitCode);
            }
        } catch (IOException | InterruptedException e) {
            LOGGER.error("Failed to start order replicator", e);
            throw new RuntimeException("Failed to start order replicator", e);
        }
    }

    private void installInitialCloudConfiguration(String streamId, String mainCloud) {
        Map<String, Object> cloudConfig = new HashMap<>();
        Properties prop = cloudPropsLib.get(mainCloud);
        if (prop != null) {
            Map<String, Object> cloudInfo = new HashMap<>();
            cloudInfo.put("properties", prop);
            cloudInfo.put("is_main", Boolean.toString(true));
            cloudConfig.put(mainCloud, cloudInfo);
        } else {
            LOGGER.warn("No properties found for cloud {}", mainCloud);
        }

        cloudConfig.put("offsetToGlobalIdx", 0);
        
        String yamlData = yaml.dump(cloudConfig);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getConfigurationPath(streamId, -1);
        try {
            createZooKeeperNode(nodePath, yamlData.getBytes());
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to create initial cloud configuration node {} in ZooKeeper", nodePath, e);
        }

        currentClouds.put(streamId, new HashSet<>(Arrays.asList(mainCloud)));
    }

    private void installDupedCloudConfiguration(String streamId, long offset, String newCloud, String mainCloud) {
        Set<String> clouds = currentClouds.get(streamId);
        clouds.add(newCloud);
        Map<String, Object> cloudConfig = new HashMap<>();
        for (String cloud : clouds) {
            Properties props = cloudPropsLib.get(cloud);
            if (props != null) {
                Map<String, Object> cloudInfo = new HashMap<>();
                cloudInfo.put("properties", props);
                if (cloud.equals(mainCloud)) {
                    cloudInfo.put("is_main", Boolean.toString(true));
                } else {
                    cloudInfo.put("is_main", Boolean.toString(false));
                }
                cloudConfig.put(cloud, cloudInfo);
            } else {
                LOGGER.warn("No properties found for cloud {}", cloud);
                continue;
            }
        }

        cloudConfig.put("offsetToGlobalIdx", currentGlobalOffset.get(streamId));

        String yamlData = yaml.dump(cloudConfig);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getConfigurationPath(streamId, offset);
        try {
            createZooKeeperNode(nodePath, yamlData.getBytes());
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to create cloud configuration node {} in ZooKeeper", nodePath, e);
        }
        currentClouds.put(streamId, clouds);
    }

    private void installMovedCloudConfiguration(String streamId, long offsetA, long offsetB, long offsetC, String oldMainCloud, String newMainCloud) {
        Map<String, Object> cloudConfig = new HashMap<>();
        Set<String> clouds = currentClouds.get(streamId);
        clouds.add(newMainCloud);
        for (String cloud : clouds) {
            Properties props = cloudPropsLib.get(cloud);
            if (props != null) {
                Map<String, Object> cloudInfo = new HashMap<>();
                cloudInfo.put("properties", props);
                if (cloud.equals(newMainCloud)) {
                    cloudInfo.put("is_main", Boolean.toString(true));
                } else {
                    cloudInfo.put("is_main", Boolean.toString(false));
                }
                cloudConfig.put(cloud, cloudInfo);
            } else {
                LOGGER.warn("No properties found for cloud {}", cloud);
                continue;
            }
        }
        cloudConfig.put("offsetA", offsetA);
        cloudConfig.put("offsetB", offsetB);
        cloudConfig.put("offsetC", offsetC);
        cloudConfig.put("offsetToGlobalIdx", currentGlobalOffset.get(streamId));

        String yamlData = yaml.dump(cloudConfig);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getConfigurationPath(streamId, offsetB);
        try {
            createZooKeeperNode(nodePath, yamlData.getBytes());
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to create cloud configuration node {} in ZooKeeper", nodePath, e);
        }
        clouds.remove(oldMainCloud);
        currentClouds.put(streamId, clouds);
    }

    private void installCollapsedCloudConfiguration(String streamId, long offsetE, String collapseCloud, String mainCloud) {
        Map<String, Object> cloudConfig = new HashMap<>();
        Properties prop = cloudPropsLib.get(mainCloud);
        if (prop != null) {
            Map<String, Object> cloudInfo = new HashMap<>();
            cloudInfo.put("properties", prop);
            cloudInfo.put("is_main", Boolean.toString(true));
            cloudConfig.put(mainCloud, cloudInfo);
        } else {
            LOGGER.warn("No properties found for cloud {}", mainCloud);
        }

        String yamlData = yaml.dump(cloudConfig);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getConfigurationPath(streamId, offsetE);
        try {
            createZooKeeperNode(nodePath, yamlData.getBytes());
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to create cloud configuration node {} in ZooKeeper", nodePath, e);
        }
        currentClouds.get(streamId).remove(collapseCloud);
    }

    private void installRecoveredCloudConfiguration(String streamId, long offset, String recoveredCloud, String mainCloud) {
        Map<String, Object> cloudConfig = new HashMap<>();
        Set<String> clouds = currentClouds.get(streamId);
        clouds.add(recoveredCloud);
        clouds.remove(mainCloud);
        for (String cloud : clouds) {
            Properties props = cloudPropsLib.get(cloud);
            if (props != null) {
                Map<String, Object> cloudInfo = new HashMap<>();
                cloudInfo.put("properties", props);
                if (cloud.equals(recoveredCloud)) {
                    cloudInfo.put("is_main", Boolean.toString(true));
                } else {
                    cloudInfo.put("is_main", Boolean.toString(false));
                }
                cloudConfig.put(cloud, cloudInfo);
            } else {
                LOGGER.warn("No properties found for cloud {}", cloud);
                continue;
            }
        }

        String yamlData = yaml.dump(cloudConfig);
        LOGGER.debug("\n{}", yamlData);
        String nodePath = ZooKeeperPaths.getConfigurationPath(streamId, offset);
        try {
            createZooKeeperNode(nodePath, yamlData.getBytes());
        } catch (KeeperException | InterruptedException e) {
            LOGGER.error("Failed to create cloud configuration node {} in ZooKeeper", nodePath, e);
        }
        currentClouds.put(streamId, clouds);
    }
        

    long getTransitionalRecordCount(String srcCloud, String dstCloud, String streamId, long offsetA) {
        SkyLogMoveHelper helper = new SkyLogMoveHelper();
        long count = 0;

        Map<String, Long> latencyMap = new LinkedHashMap<>();
        long startTime = System.currentTimeMillis();

        LogReader<ConsumerRecord<String, byte[]>> srcReader = LogReader.createReader(
                cloudPropsLib.get(srcCloud).getProperty("log_type"), streamId, 0, cloudPropsLib.get(srcCloud));

        long srcReaderCreateTime = System.currentTimeMillis() - startTime;
        latencyMap.put("src_reader_created", srcReaderCreateTime);

        srcReader.seek(offsetA + 1);

        long srcReaderSeekTime = System.currentTimeMillis() - startTime;
        latencyMap.put("src_reader_seeked", srcReaderSeekTime);

        // Keep reading until we see a B type record
        boolean foundBRecord = false;
        while (!foundBRecord) {
            Iterable<ConsumerRecord<String, byte[]>> records = srcReader.read(100, 0);
            for (ConsumerRecord<String, byte[]> record : records) {
                try {
                    SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
                    count++;  // record B is also counted
                    if (skyLogRecord.getType() == SkyLogRecord.Type.B) {
                        foundBRecord = true;
                        break;
                    }
                    if (skyLogRecord.getType() == SkyLogRecord.Type.RECORD) {
                        helper.addSrcStreamRecord(SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()));
                    }
                } catch (Exception e) {
                    LOGGER.error("Failed to deserialize record at offset {}", record.offset(), e);
                }
            }
        }

        srcReader.close();

        long srcReaderreadTime = System.currentTimeMillis() - startTime;
        latencyMap.put("src_reader_read", srcReaderreadTime);
        
        LogReader<ConsumerRecord<String, byte[]>> dstReader = LogReader.createReader(
                cloudPropsLib.get(dstCloud).getProperty("log_type"), streamId, 0, cloudPropsLib.get(dstCloud));

        long dstReaderCreateTime = System.currentTimeMillis() - startTime;
        latencyMap.put("dst_reader_created", dstReaderCreateTime);

        // Read destination stream from beginning until C type record
        boolean foundCRecord = false;
        while (!foundCRecord) {
            Iterable<ConsumerRecord<String, byte[]>> records = dstReader.read(100, 0);
            for (ConsumerRecord<String, byte[]> record : records) {
                try {
                    SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
                    if (skyLogRecord.getType() == SkyLogRecord.Type.C) {
                        foundCRecord = true;
                        count++;  // record C is also counted 
                        break;
                    }
                    if (skyLogRecord.getType() == SkyLogRecord.Type.RECORD && !helper.checkIfDelivered(
                            SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()))) {
                        count++;
                    }
                } catch (Exception e) {
                    LOGGER.error("Failed to deserialize record at offset {}", record.offset(), e);
                }
            }
        }

        dstReader.close();

        long dstReaderReadTime = System.currentTimeMillis() - startTime;
        latencyMap.put("dst_reader_read", dstReaderReadTime);

        LOGGER.info("[TIME] Transitional record count={} latencies: {}", count, latencyMap);

        return count;
    }

    private Pair<String, Long> getGlobalDurablePosition(String failCloud, String streamId, int shardId) {
        long minDurablePosition = Long.MAX_VALUE;
        String minDurableCloud = "";
        for (String cloud : cloudPropsLib.keySet()) {
            if (!cloud.equals(failCloud) && !cloud.equals("other")) {
                long localDurablePosition = getLocalDurablePosition(cloud, streamId, shardId);
                LOGGER.info("Local durable position for stream {} on cloud {} is {}", streamId, cloud, localDurablePosition);
                if (localDurablePosition < minDurablePosition) {
                    minDurablePosition = localDurablePosition;
                    minDurableCloud = cloud;
                }
            }
        }
        return Pair.of(minDurableCloud, minDurablePosition);
    }

    private long getLocalDurablePosition(String cloud, String streamId, int shardId) {
        // Simplification: the cloud's current tail stands in for its durable position.
        return getCurrentTail(cloud, streamId);
    }

    public void close() {
        if (logAdmins != null) {
            for (LogAdmin admin : logAdmins.values()) {
                if (admin != null) {
                    try {
                        admin.close();
                    } catch (Exception e) {
                        LOGGER.warn("Error closing LogAdmin", e);
                    }
                }
            }
            logAdmins.clear();
        }

        // Close ZooKeeper connection
        if (zooKeeper != null) {
            try {
                zooKeeper.close();
                LOGGER.info("ZooKeeper connection closed for SkyLogAdmin");
            } catch (InterruptedException e) {
                LOGGER.warn("Error closing ZooKeeper connection for SkyLogAdmin", e);
            }
        }

        LOGGER.info("SkyLogAdmin closed");
    }
}
