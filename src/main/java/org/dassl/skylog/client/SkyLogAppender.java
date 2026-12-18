package org.dassl.skylog.client;

import lombok.Getter;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.ZooKeeper;
import org.dassl.skylog.PropertiesUtils;
import org.dassl.skylog.SkyLogRecord;
import org.dassl.skylog.broker.AdminOp;
import org.dassl.skylog.utils.ZooKeeperPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;


public class SkyLogAppender implements ClientAppender {
    static Logger LOGGER = LoggerFactory.getLogger(SkyLogAppender.class);

    private Map<String, LogAppender> logAppenders;
    private final Object logAppendersLock = new Object();
    @Getter private String clientId;
    private ClientSequencer sequencer;
    private String mainCloud;
    private String mode; // "order" or "data"
    private CuratorFramework curatorClient;
    private CuratorCache curatorCache;
    private String streamId;
    private boolean sealed = false;
    List<CompletableFuture<Long>> futures = new ArrayList<>();

    // Connection monitoring
    private Map<String, Integer> consecutiveFailures = new HashMap<>();
    private static final int FAILURE_THRESHOLD = 1; // Consider disconnected after N consecutive failures

    // Shared watermark reader infrastructure
    private static final Map<String, WatermarkReader> watermarkReaders = new ConcurrentHashMap<>();
    private static final Map<String, AtomicInteger> watermarkReaderRefCounts = new ConcurrentHashMap<>();
    private static final ExecutorService watermarkExecutor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r);
        t.setDaemon(true);
        t.setName("WatermarkReader-" + t.getId());
        return t;
    });
    private WatermarkReader myWatermarkReader;

    static {
        try {
            Class.forName("org.dassl.skylog.client.KafkaAppender");
        } catch (ClassNotFoundException e) {
            LOGGER.error("SkyLogAppender class not found", e);
        }
    }

    public SkyLogAppender(String streamId, int shardId, String clientId) {
        initWithProps(streamId, shardId, PropertiesUtils.fromResource(), clientId, "order"); // default to order mode
    }

    public SkyLogAppender(String streamId, int shardId, Map<String, Properties> props) {
        initWithProps(streamId, shardId, props, "0", "order"); // default to order mode
    }

    public SkyLogAppender(String streamId, int shardId, String clientId, String mode) {
        initWithProps(streamId, shardId, PropertiesUtils.fromResource(), clientId, mode);
    }

    public SkyLogAppender(String streamId, int shardId, Map<String, Properties> props, String mode) {
        initWithProps(streamId, shardId, props, "0", mode);
    }

    public SkyLogAppender(String streamId, int shardId, String zkConnect, String clientId, String mode) {
        this.streamId = streamId;
        this.clientId = clientId;
        initializeZooKeeper(zkConnect);
        Map<String, Properties> zkProps = fetchConfigurationFromZooKeeper();
        if (zkProps != null && !zkProps.isEmpty()) {
            initWithProps(streamId, shardId, zkProps, clientId, mode);
        } else {
            LOGGER.error("Failed to fetch configuration from ZooKeeper for stream {}", streamId);
            throw new RuntimeException("No configuration found in ZooKeeper for stream: " + streamId);
        }
    }

    private void initWithProps(String streamId, int shardId, Map<String, Properties> props, String id, String mode) {
        this.logAppenders = new HashMap<>();
        this.clientId = id;
        this.sequencer = new ClientSequencer();
        this.mode = mode;
        this.streamId = streamId;

        LOGGER.debug("Props: {}", props);

        props.forEach((cloudName, prop) -> {
            if (cloudName.equals("other")) { return; }
            String logType = prop.getProperty("log_type");
            if (Boolean.valueOf(prop.getProperty("is_main"))) {
                if (mainCloud != null) {
                    LOGGER.warn("Multiple main clouds exist! Overwriting current main cloud {}", mainCloud);
                }
                mainCloud = cloudName;
            }
            logAppenders.put(cloudName, LogAppender.createAppender(logType, streamId, shardId, prop));
            LOGGER.debug("Created log appender for {}", cloudName);
        });
        
        LOGGER.debug("SkyLogAppender initialized in {} mode", mode);

        if (props.containsKey("other")) {
            String zookeeperConnect = props.get("other").getProperty("zookeeper.connect");
            if (zookeeperConnect != null) {
                initializeZooKeeper(zookeeperConnect);
            }
        }
    }

    private void initializeWatermarkReader(String streamId, int shardId, Map<String, Properties> props) {
        Properties mainCloudProps = props.get(mainCloud);
        if (mainCloudProps == null) {
            LOGGER.warn("No main cloud properties found for watermark reader initialization");
            return;
        }

        // Use streamId as the key for sharing readers
        watermarkReaderRefCounts.putIfAbsent(streamId, new AtomicInteger(0));

        synchronized (watermarkReaders) {
            WatermarkReader reader = watermarkReaders.get(streamId);

            if (reader == null) {
                reader = new WatermarkReader(streamId, shardId, mainCloudProps);
                watermarkReaders.put(streamId, reader);
                watermarkExecutor.submit(reader);
                LOGGER.info("Created and started new WatermarkReader for stream {}", streamId);
            }

            watermarkReaderRefCounts.get(streamId).incrementAndGet();
            myWatermarkReader = reader;
        }
    }

    private void initializeZooKeeper(String zookeeperConnect) {
        try {
            curatorClient = CuratorFrameworkFactory.newClient(
                zookeeperConnect,
                10000,
                1000,
                new ExponentialBackoffRetry(1000, 3)
            );

            curatorClient.start();
            curatorClient.blockUntilConnected();

            registerAppenderInZooKeeper();
            LOGGER.debug("Curator client initialized for appender {}", clientId);
        } catch (InterruptedException e) {
            LOGGER.error("Failed to initialize Curator client for appender {}", clientId, e);
            throw new RuntimeException("Failed to initialize ZooKeeper connection", e);
        }
    }

    private Map<String, Properties> fetchConfigurationFromZooKeeper() {
        try {
            String configurationsPath = ZooKeeperPaths.getStreamConfigurationsPath(streamId);

            // Get all configuration nodes and find the latest one
            List<String> configNodes = curatorClient.getChildren().forPath(configurationsPath);
            if (configNodes.isEmpty()) {
                LOGGER.warn("No configuration nodes found for stream {}", streamId);
                return null;
            }

            // Find the latest configuration (highest offset)
            String latestConfigNode = configNodes.stream()
                .max((a, b) -> Long.compare(Long.parseLong(a), Long.parseLong(b)))
                .orElse(null);

            if (latestConfigNode == null) {
                LOGGER.warn("No valid configuration node found for stream {}", streamId);
                return null;
            }

            String configPath = ZooKeeperPaths.getConfigurationPath(streamId, Long.parseLong(latestConfigNode));
            byte[] configData = curatorClient.getData().forPath(configPath);

            if (configData == null || configData.length == 0) {
                LOGGER.warn("Empty configuration data found at {}", configPath);
                return null;
            }

            // Parse YAML configuration
            String yamlData = new String(configData);
            Yaml yaml = new Yaml();
            @SuppressWarnings("unchecked")
            Map<String, Object> configMap = (Map<String, Object>) yaml.load(yamlData);

            Map<String, Properties> props = new HashMap<>();

            // Convert configuration to Properties format
            for (Map.Entry<String, Object> entry : configMap.entrySet()) {
                String cloudName = entry.getKey();

                // Skip non-cloud entries
                if ("offsetToGlobalIdx".equals(cloudName) || "offsetA".equals(cloudName) ||
                    "offsetB".equals(cloudName) || "offsetC".equals(cloudName)) {
                    continue;
                }

                if (entry.getValue() instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> cloudInfo = (Map<String, Object>) entry.getValue();

                    if (cloudInfo.containsKey("properties")) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> propMap = (Map<String, Object>) cloudInfo.get("properties");
                        Properties cloudProps = PropertiesUtils.fromMap(propMap);

                        // Add is_main flag if present
                        if (cloudInfo.containsKey("is_main")) {
                            cloudProps.setProperty("is_main", cloudInfo.get("is_main").toString());
                        }

                        props.put(cloudName, cloudProps);
                    }
                }
            }

            LOGGER.debug("Successfully fetched configuration from ZooKeeper for stream {} with {} clouds",
                streamId, props.size());
            return props;

        } catch (Exception e) {
            LOGGER.error("Failed to fetch configuration from ZooKeeper for stream {}", streamId, e);
            return null;
        }
    }

    private void registerAppenderInZooKeeper() {
        try {
            String appendersDir = ZooKeeperPaths.getStreamAppendersPath(streamId);
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            
            // Check if the appenders directory exists
            if (curatorClient.checkExists().forPath(appendersDir) == null) {
                LOGGER.warn("Appenders directory {} does not exist. Cannot register appender {}", appendersDir, clientId);
                return;
            }
            
            // Set up CuratorCache to watch data changes on the appenders directory
            curatorCache = CuratorCache.build(curatorClient, appendersDir);
            curatorCache.listenable().addListener(new CuratorCacheListener() {
                @Override
                public void event(Type type, ChildData oldData, ChildData data) {
                    if (type == Type.NODE_CHANGED && data != null && data.getPath().equals(appendersDir)) {
                        LOGGER.debug("Appenders directory data changed");
                        
                        byte[] nodeData = data.getData();
                        if (nodeData != null && nodeData.length > 0) {
                            String yamlData = new String(nodeData);
                            Yaml yaml = new Yaml();
                            @SuppressWarnings("unchecked")
                            Map<String, Object> parsedData = (Map<String, Object>) yaml.load(yamlData);

                            String operationStr = (String) parsedData.get("operation");
                            AdminOp operation = AdminOp.fromString(operationStr);
                            switch (operation) {
                                case DUP:
                                    handleDupOperation(parsedData);
                                    break;
                                case INIT_MOVE:
                                    handleInitMoveOperation(parsedData);
                                    break;
                                case MOVE:
                                    handleMoveOperation(parsedData);
                                    break;
                                case COLLAPSE:
                                    handleCollapseOperation(parsedData);
                                    break;
                                case SEAL:
                                    handleSealOperation();
                                    break;
                                case UNSEAL:
                                    handleUnsealOperation();
                                    break;
                                case RECOVER:
                                    handleRecoverOperation(parsedData);
                                    break;
                                default:
                                    LOGGER.error("Unknown operation {}", operation);
                            }
                        }
                    }
                }
            });
            
            curatorCache.start();
            
            // Create the appender node if it doesn't exist
            if (curatorClient.checkExists().forPath(appenderPath) == null) {
                curatorClient.create()
                    .withMode(CreateMode.EPHEMERAL)
                    .forPath(appenderPath, new byte[0]);
            } else {
                LOGGER.info("Appender {} already registered in ZooKeeper", clientId);
            }
        } catch (Exception e) {
            LOGGER.error("Failed to register appender {} in ZooKeeper", clientId, e);
        }
    }

    public CompletableFuture<Long> send(byte[] bytes) throws RuntimeException {
        if (sealed) {
            return CompletableFuture.completedFuture(-2L);
        }

        try {
            byte[] payload = SkyLogRecord.of(clientId, sequencer.next(), SkyLogRecord.Type.RECORD, bytes).serialize();

            if ("order".equals(mode)) {
                // Order replicator mode: send to both clouds and return main cloud future ref
                AtomicReference<CompletableFuture<Long>> mainFutureRef = new AtomicReference<>();

                for (Map.Entry<String, LogAppender> entry : logAppenders.entrySet()) {
                    CompletableFuture<Long> future = entry.getValue().send(payload);

                    if (entry.getKey().equals(mainCloud)) {
                        mainFutureRef.set(future);
                    }
                    futures.add(future);
                }

                return mainFutureRef.get();
            } else {
                // Data replicator mode: only append to main cloud and return its future ref
                LogAppender mainCloudAppender = logAppenders.get(mainCloud);
                CompletableFuture<Long> future = mainCloudAppender.send(payload);
                futures.add(future);
                return future;
            }
        } catch (IOException e) {
            throw new RuntimeException("Serialization failed", e);
        }
    }

    public long sendAllSync(byte[] bytes) throws RuntimeException {
        if (sealed) {
            return -2L;
        }

        try {
            byte[] payload = SkyLogRecord.of(clientId, sequencer.next(), SkyLogRecord.Type.RECORD, bytes).serialize();

            // Send to all clouds and collect futures
            List<CompletableFuture<Long>> allFutures = new ArrayList<>();
            AtomicReference<CompletableFuture<Long>> mainCloudFutureRef = new AtomicReference<>();

            for (Map.Entry<String, LogAppender> entry : logAppenders.entrySet()) {
                String cloudName = entry.getKey();
                CompletableFuture<Long> future = entry.getValue().send(payload);

                // Monitor future for connection failures
                future.whenComplete((result, exception) -> {
                    if (exception != null) {
                        handleSendFailure(cloudName, exception);
                    }
                });

                allFutures.add(future);

                if (cloudName.equals(mainCloud)) {
                    mainCloudFutureRef.set(future);
                }
            }

            // Wait for all futures to complete
            CompletableFuture<Void> allComplete = CompletableFuture.allOf(
                allFutures.toArray(new CompletableFuture[0])
            );

            // Block until all complete
            allComplete.join();

            // Return the offset from main cloud
            long offset = mainCloudFutureRef.get().join();

            try {
                waitForWatermark(offset);
            } catch (TimeoutException e) {
                handleSendFailure(mainCloud, e);
                throw new RuntimeException(e.getMessage());
            }

            return offset;
        } catch (IOException e) {
            throw new RuntimeException("Serialization failed", e);
        }
    }

    private void waitForWatermark(long offset) throws TimeoutException {
        long startTime = System.currentTimeMillis();
        long timeoutMs = 10000; // 10 seconds timeout

        while (true) {
            long currentWatermark = getWatermarkOffset();
            if (currentWatermark >= offset) {
                return;
            }

            if (System.currentTimeMillis() - startTime > timeoutMs) {
                throw new TimeoutException("Timeout waiting for watermark to reach offset " + offset);
            }
        }
    }

    public long getWatermarkOffset() {
        if (myWatermarkReader != null) {
            return myWatermarkReader.getLatestWatermark();
        }
        return Long.MAX_VALUE;
    }

    private void cleanupWatermarkReader() {
        if (myWatermarkReader == null || streamId == null) {
            return;
        }

        synchronized (watermarkReaders) {
            AtomicInteger refCount = watermarkReaderRefCounts.get(streamId);
            if (refCount != null) {
                int currentCount = refCount.decrementAndGet();
                LOGGER.debug("WatermarkReader for stream {} now has {} references", streamId, currentCount);

                if (currentCount <= 0) {
                    WatermarkReader reader = watermarkReaders.remove(streamId);
                    watermarkReaderRefCounts.remove(streamId);

                    if (reader != null) {
                        reader.shutdown();
                        LOGGER.info("Shut down WatermarkReader for stream {}", streamId);
                    }
                }
            }
        }

        myWatermarkReader = null;
    }

    public void close() { close(true); }
    
    public void close(boolean normalClose) {
        if (normalClose) {
            CompletableFuture<Void> allReplicasDone = CompletableFuture.allOf(
                futures.toArray(new CompletableFuture[0])
            );
            allReplicasDone.join();
        }

        logAppenders.values().forEach(appender -> {
            try {
                appender.close();
            } catch (Exception e) {
                LOGGER.warn("Error closing appender", e);
            }
        });

        cleanupWatermarkReader();

        // Close Curator client
        if (curatorCache != null && normalClose) {
            try {
                curatorCache.close();
            } catch (Exception e) {
                LOGGER.warn("Error closing CuratorCache for appender {}", clientId, e);
            }
        }

        if (curatorClient != null) {
            if (normalClose) {
                curatorClient.close();
            } else {
                try {
                    ZooKeeper zk = curatorClient.getZookeeperClient().getZooKeeper();

                    // Access the ClientCnxn which manages the connection
                    Field cnxnField = ZooKeeper.class.getDeclaredField("cnxn");
                    cnxnField.setAccessible(true);
                    Object clientCnxn = cnxnField.get(zk);

                    // Get the SendThread which sends heartbeats
                    Field sendThreadField = clientCnxn.getClass().getDeclaredField("sendThread");
                    sendThreadField.setAccessible(true);
                    Thread sendThread = (Thread) sendThreadField.get(clientCnxn);

                    if (sendThread != null && sendThread.isAlive()) {
                        // Suspend the thread - stops heartbeats but doesn't close anything
                        sendThread.suspend(); // Deprecated but works for testing

                        LOGGER.warn("Suspended heartbeat thread for appender {} on stream {}. " +
                                "Session will timeout on server after configured timeout period.",
                                clientId, streamId);
                    }

                } catch (Exception e) {
                    LOGGER.error("Failed to suspend heartbeat thread for appender {}", clientId, e);
                }
            }
        }
    }

    private void handleDupOperation(Map<String, Object> parsedData) {
        try {
            String cloudName = (String) parsedData.get("cloudName");
            @SuppressWarnings("unchecked")
            Properties properties = PropertiesUtils.fromMap((Map<String, Object>) parsedData.get("properties"));
            
            // Connect to the specified cloud and add appender to logAppenders. A DUP for a cloud we
            // already write to (a controller re-sending it after a restart) is only re-ACKed.
            boolean alreadyDuped;
            synchronized (logAppendersLock) {
                alreadyDuped = logAppenders.containsKey(cloudName);
            }
            if (!alreadyDuped) {
                String logType = properties.getProperty("log_type");
                LogAppender newAppender = LogAppender.createAppender(logType, streamId, 0, properties);
                synchronized (logAppendersLock) {
                    logAppenders.put(cloudName, newAppender);
                }
            }
            
            // Write response to individual appender node
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.DUP_ACK + ":" + cloudName;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
        } catch (Exception e) {
            LOGGER.error("Error handling DUP operation", e);
        }
    }

    private void handleInitMoveOperation(Map<String, Object> parsedData) {
        try {
            String cloudName = (String) parsedData.get("cloudName");
            @SuppressWarnings("unchecked")
            Properties properties = PropertiesUtils.fromMap((Map<String, Object>) parsedData.get("properties"));

            LOGGER.info("Received INIT_MOVE operation for cloud {}", cloudName);

            // Connect to the specified cloud and add appender to logAppenders
            String logType = properties.getProperty("log_type");
            LogAppender newAppender = LogAppender.createAppender(logType, streamId, 0, properties);
            synchronized (logAppendersLock) {
                logAppenders.put(cloudName, newAppender);
            }

            LOGGER.info("Added new appender for cloud {} in response to INIT_MOVE operation", cloudName);

            // Write response to individual appender node
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.INIT_MOVE_ACK + ":" + cloudName;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
            LOGGER.info("Sent INIT_MOVE acknowledgment for cloud {}", cloudName);
        } catch (Exception e) {
            LOGGER.error("Error handling INIT_MOVE operation", e);
        }
    }

    private void handleMoveOperation(Map<String, Object> parsedData) {
        try {
            String cloudName = (String) parsedData.get("cloudName");
            String fromCloud = (String) parsedData.get("fromCloud");
            LOGGER.info("Received MOVE operation from cloud {} to cloud {}", fromCloud, cloudName);

            // Disconnect from the specified cloud and remove the appender
            LogAppender removedAppender = null;
            synchronized (logAppendersLock) {
                removedAppender = logAppenders.remove(fromCloud);
                mainCloud = cloudName;
            }
            
            if (removedAppender != null) {
                removedAppender.close();
                LOGGER.info("Disconnected and removed appender for cloud {} in response to MOVE operation", cloudName);
            } else {
                LOGGER.warn("No appender found for cloud {} during MOVE operation", cloudName);
            }

            // Write response to individual appender node
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.MOVE_ACK + ":" + cloudName;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
            LOGGER.info("Sent MOVE acknowledgment for cloud {}", cloudName);
        } catch (Exception e) {
            LOGGER.error("Error handling MOVE operation", e);
        }
    }

    private void handleCollapseOperation(Map<String, Object> parsedData) {
        try {
            String fromCloud = (String) parsedData.get("fromCloud");
            LOGGER.debug("Received COLLAPSE operation to disconnect from cloud {}", fromCloud);

            LogAppender removedAppender = null;
            synchronized (logAppendersLock) {
                removedAppender = logAppenders.remove(fromCloud);
            }

            if (removedAppender != null) {
                removedAppender.close();
                LOGGER.debug("Disconnected and removed appender for cloud {} in response to COLLAPSE operation", fromCloud);
            } else {
                LOGGER.warn("No appender found for cloud {} during COLLAPSE operation", fromCloud);
            }

            // Write response to individual appender node
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.COLLAPSE_ACK + ":" + fromCloud;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
            LOGGER.debug("Sent COLLAPSE acknowledgment for cloud {}", fromCloud);
        } catch (Exception e) {
            LOGGER.error("Error handling COLLAPSE operation", e);
        }
    }

    private void handleSealOperation() {
        sealed = true;
        try {
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.SEAL_ACK.toString() + ":" + clientId;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
        } catch (Exception e) {
            LOGGER.error("Error handling SEAL operation", e);
        }
    }

    private void handleUnsealOperation() {
        sealed = false;
        try {
            String appenderPath = ZooKeeperPaths.getAppenderPath(streamId, clientId);
            String response = AdminOp.UNSEAL_ACK.toString() + ":" + clientId;
            curatorClient.setData().forPath(appenderPath, response.getBytes());
        } catch (Exception e) {
            LOGGER.error("Error handling UNSEAL operation", e);
        }
    }

    private void handleRecoverOperation(Map<String, Object> parsedData) {
        try {
            String failCloud = (String) parsedData.get("fromCloud");
            String nextCloud = (String) parsedData.get("cloudName");
            LOGGER.info("Received RECOVER operation to switch from failed cloud {} to cloud {}", failCloud, nextCloud);

            synchronized (logAppendersLock) {
                LogAppender failedAppender = logAppenders.remove(failCloud);
                if (failedAppender != null) failedAppender.close();
                if (failCloud.equals(mainCloud)) {
                    cleanupWatermarkReader();
                    mainCloud = nextCloud;
                    sealed  = false;
                }
            }
        } catch (Exception e) {
            LOGGER.error("Error handling RECOVER operation", e);
        }
    }

    private boolean isConnectionException(Throwable exception) {
        if (exception == null) {
            return false;
        }

        // Check the exception and its cause chain for connection-related exceptions
        Throwable current = exception;
        while (current != null) {
            String exceptionName = current.getClass().getName();
            if (exceptionName.contains("NetworkException") ||
                exceptionName.contains("TimeoutException") ||
                exceptionName.contains("DisconnectException") ||
                exceptionName.contains("BrokerNotAvailableException") ||
                exceptionName.contains("NotLeaderForPartitionException") ||
                exceptionName.contains("LeaderNotAvailableException")) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private void handleSendFailure(String cloudName, Throwable exception) {
        if (isConnectionException(exception)) {
            int failures = consecutiveFailures.merge(cloudName, 1, Integer::sum);

            LOGGER.warn("Send failure to cloud {} (consecutive failures: {}): {}",
                cloudName, failures, exception.getMessage());

            if (failures >= FAILURE_THRESHOLD) {
                onBrokerDisconnected(cloudName, exception);
            }
        } else {
            // Not a connection exception, reset consecutive failures
            consecutiveFailures.put(cloudName, 0);
        }
    }

    private void onBrokerDisconnected(String cloudName, Throwable exception) {
        synchronized (logAppendersLock) {
            LogAppender logAppender = logAppenders.remove(cloudName);
            if (logAppender != null) {
                logAppender.close();
                if (cloudName.equals(mainCloud)) {
                    cleanupWatermarkReader();
                    sealed = true;  // waiting for admin to recover
                }
            }
        }
    }
}
