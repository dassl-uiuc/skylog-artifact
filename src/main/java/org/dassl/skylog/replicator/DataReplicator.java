package org.dassl.skylog.replicator;

import org.dassl.skylog.DataRecordBatch;
import org.dassl.skylog.PropertiesUtils;
import org.dassl.skylog.client.LogAppender;
import org.dassl.skylog.client.LogReader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.StreamSupport;
import org.apache.kafka.clients.consumer.ConsumerRecord;

public class DataReplicator implements Runnable {
    static Logger LOGGER = LoggerFactory.getLogger(DataReplicator.class);
    
    private static class OrderedBatch {
        private final List<byte[]> records;
        private final long batchNumber;
        
        public OrderedBatch(List<byte[]> records, long batchNumber) {
            this.records = new ArrayList<>(records);
            this.batchNumber = batchNumber;
        }
        
        public List<byte[]> getRecords() { return records; }
        public long getBatchNumber() { return batchNumber; }
    }

    private LogReader<ConsumerRecord<String, byte[]>> srcLogClient;
    private List<LogAppender> dstLogClients = new ArrayList<>(); 
    private long totalRecordsReplicated = 0;
    private int minBatchSize = 200;
    private int maxBatchSize = 200;
    private List<byte[]> recordBuffer = new ArrayList<>();
    private long lastRecordTimestamp = System.currentTimeMillis();
    private static final long FLUSH_TIMEOUT_MS = 250; 
    private int consecutiveEmptyPolls = 0;
    private static final int MAX_EMPTY_POLLS_BEFORE_FLUSH = 10; 
    private static final int NUM_PRODUCERS = 1;
    private final ExecutorService producerPool = Executors.newFixedThreadPool(NUM_PRODUCERS);
    private final BlockingQueue<OrderedBatch> batchQueue = new LinkedBlockingQueue<>(1000);
    private final AtomicLong globalBatchNumber = new AtomicLong(0);
    private volatile boolean running = true;


    static {
        try {
            Class.forName("org.dassl.skylog.client.KafkaAppender");
        } catch (ClassNotFoundException e) {
            LOGGER.error("SkyLogAppender class not found", e);
        }

        try {
            Class.forName("org.dassl.skylog.client.KafkaReader");
        } catch (ClassNotFoundException e) {
            LOGGER.error("SkyLogReader class not found", e);
        }
    } 

    public DataReplicator(String srcCloud, String dstCloud, String srcStream, String dstStream, int srcShard, int dstShard) {
        if (srcCloud.matches("cloud\\d+") && dstCloud.matches("cloud\\d+")) {
            initWithProps(
                    srcStream,
                    dstStream,
                    srcShard,
                    dstShard,
                    PropertiesUtils.fromResource(
                            String.format("clouds_local%s_dst%s_datarep.yml", srcCloud.replace("cloud", ""), dstCloud.replace("cloud", ""))));
        } else {
            initWithProps(srcStream, dstStream, srcShard, dstShard, PropertiesUtils.fromResource("order.yml"));
        }
    }

    public DataReplicator(String srcStream, String dstStream, int srcShard, int dstShard, Map<String, Properties> props) {
        initWithProps(srcStream, dstStream, srcShard, dstShard, props);
    }
    
    private void createWorkerAppenders(String logType, String dstStream, int dstShard, Properties prop) {
        for (int i = 0; i < NUM_PRODUCERS; i++) {
            LogAppender workerAppender = LogAppender.createAppender(logType, dstStream, dstShard, prop);
            dstLogClients.add(workerAppender);
            producerPool.submit(new ProducerWorker(i, workerAppender));
        }
        LOGGER.info("Created {} producer workers", NUM_PRODUCERS);
    }
    
    private class ProducerWorker implements Runnable {
        private final int workerId;
        private final LogAppender workerAppender;
        
        public ProducerWorker(int workerId, LogAppender workerAppender) {
            this.workerId = workerId;
            this.workerAppender = workerAppender;
        }
        
        @Override
        public void run() {
            while (running) {
                try {
                    OrderedBatch batch = batchQueue.take(); 
                    processOrderedBatch(batch, workerId);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    LOGGER.error("Error in producer worker {}: {}", workerId, e.getMessage(), e);
                }
            }
        }
        
        private void processOrderedBatch(OrderedBatch batch, int workerId) {
            try {
                byte[][] batchArray = batch.getRecords().toArray(new byte[0][]);
                DataRecordBatch dataBatch = DataRecordBatch.of(batchArray, batch.getBatchNumber());
                byte[] serializedBatch = dataBatch.serialize();
                workerAppender.send(serializedBatch); 
                totalRecordsReplicated += batchArray.length;
                LOGGER.info("Worker {}: Batch {} processed {} records", workerId, batch.getBatchNumber(), batchArray.length);
            } catch (Exception e) {
                LOGGER.error("Worker {} failed to process batch {}: {}", workerId, batch.getBatchNumber(), e.getMessage(), e);
            }
        }
    }

    private void initWithProps(String srcStream, String dstStream, int srcShard, int dstShard, Map<String, Properties> props) {
        props.forEach((cloudName, prop) -> {
            if (cloudName.equals("other")) {
                return;
            }
            String logType = prop.getProperty("log_type");
            if (Boolean.parseBoolean(prop.getProperty("is_main"))) {
                srcLogClient = LogReader.createReader(logType, srcStream, srcShard, prop);
                LOGGER.info("Created log reader for stream {} on {}", srcStream, cloudName);
            } else {
                createWorkerAppenders(logType, dstStream, dstShard, prop);
            }
        });
    }

    private void replicateRecords() throws IOException {
        long start = System.currentTimeMillis();
        int successCount = 0;
        int errorCount = 0;
        
        List<ConsumerRecord<String, byte[]>> extractedRecords = StreamSupport.stream(srcLogClient.read(100000, 0).spliterator(), false)
                .filter(r -> r != null && r.value() != null)
                .collect(Collectors.toList());

        extractedRecords.stream()
                .map(ConsumerRecord::value)
                .forEach(recordBuffer::add);
        
        if (extractedRecords.isEmpty()) {
            consecutiveEmptyPolls++;
        } else {
            consecutiveEmptyPolls = 0;
            lastRecordTimestamp = System.currentTimeMillis();
        }
        
        boolean shouldFlush = false;
        String flushReason = "";
        
        if (recordBuffer.size() >= minBatchSize) {
            shouldFlush = true;
            flushReason = "reached minBatchSize";
        } else if (recordBuffer.size() > 0) {
            long timeSinceLastRecord = System.currentTimeMillis() - lastRecordTimestamp;
            if (timeSinceLastRecord >= FLUSH_TIMEOUT_MS) {
                shouldFlush = true;
                flushReason = String.format("timeout (%d ms since last record)", timeSinceLastRecord);
            } else if (consecutiveEmptyPolls >= MAX_EMPTY_POLLS_BEFORE_FLUSH) {
                shouldFlush = true;
                flushReason = String.format("%d consecutive empty polls", consecutiveEmptyPolls);
            }
        }
        
        if (!shouldFlush) {
            return;
        }
        
        while (recordBuffer.size() > 0) {
            int batchSize;
            if (recordBuffer.size() < minBatchSize && (flushReason.contains("timeout") || flushReason.contains("empty polls"))) {
                batchSize = recordBuffer.size();
            } else if (recordBuffer.size() >= minBatchSize) {
                batchSize = Math.min(maxBatchSize, recordBuffer.size());
            } else {
                break;
            }
            
            List<byte[]> batchList = new ArrayList<>(recordBuffer.subList(0, batchSize));
            recordBuffer.subList(0, batchSize).clear();
            
            long batchNumber = globalBatchNumber.getAndIncrement();
            OrderedBatch orderedBatch = new OrderedBatch(batchList, batchNumber);
            
            try {
                batchQueue.put(orderedBatch); 
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                errorCount += batchList.size();
                LOGGER.error("Failed to queue batch {} with {} records", batchNumber, batchList.size(), e);
            }
        }
    }

    public void runOnce() {
        try {
            replicateRecords();
        } catch (IOException e) {
            LOGGER.error("Error during replication cycle", e);
            throw new RuntimeException(e);
        }
    }

    @Override
    public void run() {
        try {
            while (true) {  
                runOnce();
            }
        } finally {
            shutdown();
        }
    }
    
    private void shutdown() {
        running = false;
        for (LogAppender appender : dstLogClients) {
            try {
                if (appender != null) {
                    appender.close();
                }
            } catch (Exception e) {
                LOGGER.warn("Error closing worker appender: {}", e.getMessage());
            }
        }
        
        producerPool.shutdown();
        try {
            if (!producerPool.awaitTermination(30, TimeUnit.SECONDS)) {
                producerPool.shutdownNow();
            }
        } catch (InterruptedException e) {
            producerPool.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static void main(String[] args) {
        if (args.length < 6) {
            System.err.println("Usage: DataReplicator <srcCloud> <dstCloud> <srcTopic> <dstTopic> <srcShard> <dstShard> [--min-batch=N] [--max-batch=N]");
            System.exit(1);
        }

        String srcCloud = args[0];
        String dstCloud = args[1];
        String srcTopic  = args[2];
        String dstTopic  = args[3];
        int    srcShard  = Integer.parseInt(args[4]);
        int    dstShard  = Integer.parseInt(args[5]);

        DataReplicator replicator = new DataReplicator(srcCloud, dstCloud, srcTopic, dstTopic, srcShard, dstShard);
        // Optional: --min-batch=N / --max-batch=N (also accepted as "--min-batch N").
        for (int i = 6; i < args.length; i++) {
            String a = args[i];
            String value = null;
            String key = a;
            int eq = a.indexOf('=');
            if (eq >= 0) {
                key = a.substring(0, eq);
                value = a.substring(eq + 1);
            } else if (i + 1 < args.length) {
                value = args[++i];
            }
            if ("--min-batch".equals(key) && value != null) {
                replicator.minBatchSize = Integer.parseInt(value);
            } else if ("--max-batch".equals(key) && value != null) {
                replicator.maxBatchSize = Integer.parseInt(value);
            } else {
                System.err.println("Unknown DataReplicator option: " + a);
                System.exit(1);
            }
        }
        if (replicator.maxBatchSize < replicator.minBatchSize) {
            replicator.maxBatchSize = replicator.minBatchSize;
        }
        LOGGER.info("Batch size: min={}, max={}", replicator.minBatchSize, replicator.maxBatchSize);
        
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Shutdown signal received");
            replicator.shutdown();
        }));
        
        replicator.run();
    }
}  