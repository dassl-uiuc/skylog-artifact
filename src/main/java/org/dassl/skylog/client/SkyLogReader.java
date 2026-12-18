package org.dassl.skylog.client;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.retry.ExponentialBackoffRetry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.dassl.skylog.*;
import org.dassl.skylog.utils.ZooKeeperPaths;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

import org.yaml.snakeyaml.Yaml;

public class SkyLogReader implements ClientReader {
  static final boolean REMOTE_FALLBACK = Boolean.getBoolean("skylog.reader.remoteFallback");
  Logger LOGGER = LoggerFactory.getLogger(SkyLogReader.class);

  public static final String ORDER_STREAM_SUFFIX = "-order";
  public static final String WATERMK_STREAM_SUFFIX = "-watermk";
  private Map<String, LogReader<ConsumerRecord<String, byte[]>>> logReaders;
  private LogReader<ConsumerRecord<String, byte[]>> orderReader;
  private String mainCloud;
  private String currentCloud; // todo: how to tell the current cloud
  private String mode; // "order" or "data"
  private Map<SkyLogOrderInfo, SkyLogConsumerRecord> unorderedRecords;  // todo: clean up old records
  private Map<String, Long> maxSeqPerCli;
  private Map<String, Long> maxSeqPerCliOrder;
  private long maxOrderRefOffset = Long.MIN_VALUE;
  private ArrayDeque<SkyLogOrderRef> pendingOrderRefs;
  private SkyLogOrderInfo nextPendingOrderInfo;
  private List<ConsumerRecord<String, byte[]>> cachedFetchedRecords = new ArrayList<>();

  private long totalDataRecords = 0;
  private long totalBatches = 0;
  private long delayedRecords = 0;
  
  private CuratorFramework curatorClient;
  private CuratorCache configurationCache;
  private String streamId;
  private boolean startRecording = false;
  private boolean startFiltering = false;
  private boolean shouldSwitch = false;
  private SkyLogMoveHelper moveHelper = new SkyLogMoveHelper();
  boolean shouldSwitchBack = false;
  long switchBackOffset;
  long lastBatchNumber = -1;
  private ConcurrentSkipListMap<Long, ConsumerRecord<String, byte[]>> batchStore = new ConcurrentSkipListMap<>();

  // Ordered cache of cloud configurations by start offset
  private final ConcurrentSkipListMap<Long, Map<String, Object>> configurationStore = new ConcurrentSkipListMap<>();

  static {
    try {
      Class.forName("org.dassl.skylog.client.KafkaReader");
    } catch (ClassNotFoundException e) {
      e.printStackTrace();
    }
  }

  public SkyLogReader(
      String streamId, int shardId, String currentCloud, Map<String, Properties> props) {
    this(streamId, shardId, currentCloud, props, "order"); 
  }

  public SkyLogReader(
      String streamId, int shardId, String currentCloud, Map<String, Properties> props, String mode) {
    this.mode = mode;
    initWithProps(streamId, shardId, currentCloud, props, null);
  }

  public SkyLogReader(String streamId, int shardId, String zkConnect, String currentCloud, String mode) {
    this(streamId, shardId, zkConnect, currentCloud, 0L, mode, null);
  }


  public SkyLogReader(String streamId, int shardId, String zkConnect, String currentCloud, String mode, String group) {
    this(streamId, shardId, zkConnect, currentCloud, 0L, mode, group);
  }

  public SkyLogReader(String streamId, int shardId, String zkConnect, String currentCloud, long offset, String mode, String group) {
    this.streamId = streamId;
    this.mode = mode;
    initializeConfigurationWatcher(zkConnect);
    
    Map<String, Object> config;
    long configOffset = 0L;
    if (mode.equals("order")) {
      Map.Entry<Long, Map<String, Object>> configEntry = configurationStore.lowerEntry(offset);  // find the configuration that the specified offset resides in
      config = configEntry != null ? configEntry.getValue() : null;
      configOffset = configEntry != null ? configEntry.getKey() : 0L;
    } else {
      config = configurationStore.containsKey(0L) ? configurationStore.get(0L) : null;
      configOffset = 0L;
      this.lastBatchNumber = offset;  // ? in theory this might be problematic
    }
    if (config != null) {
      Map<String, Properties> props = convertConfigurationToProperties(config);
      initWithProps(streamId, shardId, currentCloud, props, group);

      if (offset > 0) {
        adjustReaderPosition(configOffset, offset);
      }
    } else {
      LOGGER.error("No initial configuration found at offset {} for stream {}", offset, streamId);
      throw new RuntimeException("No initial configuration found for stream: " + streamId);
    }
  }

  private void adjustReaderPosition(long configOffset, long offset) {
    if (mode.equals("data")) {
      logReaders.get(currentCloud).seek(offset);
      return;
    }

    if (currentCloud.equals(mainCloud)) {
      logReaders.get(mainCloud).seek(offset);  // todo: seek global offset rather than local offset
    } else {
      if (logReaders.containsKey(currentCloud)) {
        logReaders.get(currentCloud).seek(offset - configOffset);
        orderReader.seek(offset - configOffset);
      } else {
        logReaders.get(mainCloud).seek(offset);  // no stream in current cloud, seek main cloud
        LOGGER.info("Seek main cloud {} at offset {}", mainCloud, offset);
      }
    }
    // todo: handles move case
  }


  private Map<String, Properties> convertConfigurationToProperties(Map<String, Object> configuration) {
    Map<String, Properties> props = new HashMap<>();

    for (Map.Entry<String, Object> entry : configuration.entrySet()) {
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
          Map<String, Object> propsMap = (Map<String, Object>) cloudInfo.get("properties");
          Properties cloudProps = new Properties();
          if (propsMap != null) {
            propsMap.forEach((key, value) -> cloudProps.setProperty(key, value.toString()));
          }

          // Add is_main flag if present
          if (cloudInfo.containsKey("is_main")) {
            cloudProps.setProperty("is_main", cloudInfo.get("is_main").toString());
          }

          props.put(cloudName, cloudProps);
          LOGGER.info("Loaded cloud configuration for {} from configurationStore", cloudName);
        }
      }
    }

    LOGGER.info("Successfully converted configuration with {} clouds", props.size());
    return props;
  }

  private void initWithProps(
      String streamId, int shardId, String currentCloud, Map<String, Properties> props, String group) {
    this.logReaders = new HashMap<>();
    this.unorderedRecords = new HashMap<>();
    this.maxSeqPerCli = new HashMap<>();
    this.maxSeqPerCliOrder = new HashMap<>();
    this.maxOrderRefOffset = Long.MIN_VALUE;
    this.pendingOrderRefs = new ArrayDeque<>();
    this.currentCloud = currentCloud;
    this.streamId = streamId;

    LOGGER.info("Props: {}", props);

    mainCloud =
        props.entrySet().stream()
            .filter(e -> Boolean.parseBoolean(e.getValue().getProperty("is_main")))
            .map(Map.Entry::getKey)
            .findFirst()
            .orElseThrow(() -> new IllegalArgumentException("No main cloud configured"));

    Properties myProps = props.get(currentCloud);
    if (myProps != null) {
      String logType = myProps.getProperty("log_type");
      if (group != null) {
        String groupId = myProps.getProperty("group.id");
        myProps.setProperty("group.id", groupId + "-" + group);
      }

      logReaders.put(currentCloud, LogReader.createReader(logType, streamId, shardId, myProps));
      LOGGER.info("Created data-reader for {} on stream {}", currentCloud, streamId);
      if ("order".equals(mode) && !currentCloud.equals(mainCloud)) {
        String orderStream = getOrderStreamId(streamId);
        orderReader = LogReader.createReader(logType, orderStream, shardId, myProps);
        LOGGER.info("Created order-reader for {} on stream {}", currentCloud, orderStream);
      }
    } else {
      LOGGER.info("No stream in the current cloud {}, fetch from remote {}", currentCloud, mainCloud);
    }

    if ("order".equals(mode) && !currentCloud.equals(mainCloud)) {
      String mainCloudLogType = props.get(mainCloud).getProperty("log_type");
      props.get(mainCloud).put("group.id", "ondemand-reader");
      props.get(mainCloud).put("max.partition.fetch.bytes",1024*1024);
      props.get(mainCloud).put(KafkaReader.PROP_KAFKA_POLL_TIMEOUT_MS, "100");
      logReaders.put(mainCloud,
          LogReader.createReader(mainCloudLogType, streamId, shardId, props.get(mainCloud))); // todo: might not always be for the same topic and shard
      
      LOGGER.info(
          "Created main cloud reader for {} on stream {} type {} for on-demand fetching",
          mainCloud,
          streamId,
          mainCloudLogType);
    }
    
    // Initialize ZooKeeper watcher for configuration changes
    if (props.containsKey("other")) {
      String zookeeperConnect = props.get("other").getProperty("zookeeper.connect");
      if (zookeeperConnect != null) {
        initializeConfigurationWatcher(zookeeperConnect);
      }
    }
  }

  Iterable<SkyLogConsumerRecord> readMainCloud(int limit, int offset) {
    LOGGER.debug("Read from main cloud");
    return StreamSupport.stream(logReaders.get(mainCloud).read(limit, offset).spliterator(), false)
        .map(
            record -> {
              totalDataRecords++;
              try {
                SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());

                switch (skyLogRecord.getType()) {
                  case RECORD:
                    break;
                  case A:
                    startRecording = true;
                    break;
                  case B:
                    startRecording = false;
                    startFiltering = handleSpecialRecord(record.offset(), SkyLogRecord.Type.B);
                    return null;
                  case C:
                    startFiltering = false;
                    moveHelper.clean();
                    break;
                  case D:
                    shouldSwitch = handleSpecialRecord(record.offset(), SkyLogRecord.Type.D);
                    break;
                  case E:
                    break;
                }

                if (startRecording && skyLogRecord.getType().equals(SkyLogRecord.Type.RECORD)) {
                  moveHelper
                      .addSrcStreamRecord(SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()));
                }

                if (shouldSwitch && skyLogRecord.getType().equals(SkyLogRecord.Type.RECORD)) {
                  cachedFetchedRecords.add(record);  // cache the record for potential future fetches
                  return SkyLogConsumerRecord.of(
                      record.topic(),
                      record.partition(),
                      record.offset(),
                      null);
                } else if (startFiltering && skyLogRecord.getType().equals(SkyLogRecord.Type.RECORD) && moveHelper
                    .checkIfDelivered(SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()))) {
                  return SkyLogConsumerRecord.of(
                      record.topic(),
                      record.partition(),
                      record.offset(),
                      null);
                } else {
                  return SkyLogConsumerRecord.of(
                      record.topic(),
                      record.partition(),
                      record.offset(),
                      skyLogRecord.getPayloads());
                }
              } catch (Exception e) {
                LOGGER.error("Failed to deserialize or extract payloads from record {}", record, e);
                return SkyLogConsumerRecord.of(
                    record.topic(), record.partition(), record.offset(), null);
              }
            })
        .takeWhile(record -> record != null)
        .filter(record -> {
          return record.getPayloads() != null && record.getPayloads().length > 0; // todo: use a better way to filter
        })
        .collect(Collectors.toList());
  }

    private Stream<SkyLogConsumerRecord> processBatchWithReordering(ConsumerRecord<String, byte[]> record) throws IOException {
    DataRecordBatch batch = DataRecordBatch.deserialize(record.value());
    long batchNumber = batch.getBatchNumber();
    LOGGER.debug("batch number: {}, offset: {}", batchNumber, record.offset());

    if (batchNumber == lastBatchNumber + 1) {
      Stream<SkyLogConsumerRecord> currentBatchStream = Arrays.stream(batch.getRecords())
          .map(recordBytes -> {
            totalDataRecords++;
            try {
              return processSingleRecord(record.topic(), record.partition(), record.offset(), recordBytes);
            } catch (Exception e) {
              LOGGER.error("Failed to process record from batch {}", record, e);
              return SkyLogConsumerRecord.of(record.topic(), record.partition(), record.offset(), null);
            }
          });
      
      List<Stream<SkyLogConsumerRecord>> consecutiveBatches = new ArrayList<>();
      consecutiveBatches.add(currentBatchStream);
      lastBatchNumber = batchNumber;
      
      while (batchStore.containsKey(lastBatchNumber + 1)) {
        long nextBatchNumber = lastBatchNumber + 1;
        ConsumerRecord<String, byte[]> storedRecord = batchStore.remove(nextBatchNumber);
        lastBatchNumber = nextBatchNumber;
        
        try {
          org.dassl.skylog.DataRecordBatch storedBatch = org.dassl.skylog.DataRecordBatch.deserialize(storedRecord.value());
          
          Stream<SkyLogConsumerRecord> storedBatchStream = Arrays.stream(storedBatch.getRecords())
              .map(recordBytes -> {
                totalDataRecords++;
                try {
                  return processSingleRecord(storedRecord.topic(), storedRecord.partition(), storedRecord.offset(), recordBytes);
                } catch (Exception e) {
                  LOGGER.error("Failed to process record from stored batch {}", e);
                  return SkyLogConsumerRecord.of(storedRecord.topic(), storedRecord.partition(), storedRecord.offset(), null);
                }
              });
          consecutiveBatches.add(storedBatchStream);
        } catch (Exception e) {
          LOGGER.error("Failed to deserialize stored batch {}", nextBatchNumber, e);
        }
      }
      
      return consecutiveBatches.stream().flatMap(s -> s);
    } else {
      try {
        batchStore.put(batchNumber, record);
        return Stream.empty(); 
      } catch (Exception e) {
        LOGGER.error("Failed to store out-of-order batch {}", batchNumber, e);
        return Stream.empty();
      }
    }
  }

  Iterable<SkyLogConsumerRecord> readDataStream(int limit, int offset) {
    return StreamSupport.stream(logReaders.get(currentCloud).read(limit, offset).spliterator(), false)
        .flatMap(
            record -> {
              try {
                totalBatches++;
                return processBatchWithReordering(record);
              } catch (Exception batchEx) {
                totalDataRecords++;
                try {
                  return Stream.of(processSingleRecord(record.topic(), record.partition(), record.offset(), record.value()));
                } catch (Exception e) {
                  LOGGER.error("Failed to deserialize or extract payloads from record {}", record, e);
                  return Stream.of(SkyLogConsumerRecord.of(record.topic(), record.partition(), record.offset(), null));
                }
              }
            })
        .takeWhile(record -> record != null)
        .filter(record -> {
          return record.getPayloads() != null && record.getPayloads().length > 0; // todo: use a better way to filter
        })
        .collect(Collectors.toList());
  }
  
  private SkyLogConsumerRecord processSingleRecord(String topic, int partition, long offset, byte[] recordBytes) throws IOException {
    SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(recordBytes);
    switch (skyLogRecord.getType()) {
      case RECORD:
        break;
      case A:
        startRecording = true;
        break;
      case B:
        startRecording = false;
        startFiltering = handleSpecialRecord(offset, SkyLogRecord.Type.B);
        return null;
      case C:
        startFiltering = false;
        moveHelper.clean();
        break;
      case D:
        boolean shouldSwitch = handleSpecialRecord(offset, SkyLogRecord.Type.D);
        if (shouldSwitch) {
          return null;
        }
        break;
      case E:
        break;
    }

    if (startRecording && skyLogRecord.getType().equals(SkyLogRecord.Type.RECORD)) {
      moveHelper
          .addSrcStreamRecord(SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()));
    }

    if (startFiltering && skyLogRecord.getType().equals(SkyLogRecord.Type.RECORD) && moveHelper
        .checkIfDelivered(SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()))) {
      return SkyLogConsumerRecord.of(topic, partition, offset, null);
    } else {
      return SkyLogConsumerRecord.of(topic, partition, offset, skyLogRecord.getPayloads());
    }
  }

  private void readUnorderedDataRecords(
      LogReader<ConsumerRecord<String, byte[]>> logReader, int limit, int offset) {
    logReader
        .read(limit, offset)
        .forEach(
            record -> {
              try {
                totalDataRecords++;
                SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
                maxSeqPerCli.merge(skyLogRecord.getClientId(), skyLogRecord.getClientSeq(), Math::max);
                SkyLogOrderInfo orderInfo =
                    SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq());
                unorderedRecords.put(
                    orderInfo,
                    SkyLogConsumerRecord.of(
                        record.topic(), record.partition(),
                        record.offset(), skyLogRecord.getPayloads()));
              } catch (IOException e) {
                throw new RuntimeException("Deserialization failed during read", e);
              }
            });
  }

  public Optional<SkyLogConsumerRecord> fetchMainAtOffset(long offset) {
    // Check if the record is in the cached records (previously fetched from the main cloud)
    for (ConsumerRecord<String, byte[]> record : cachedFetchedRecords) {
      if (record.offset() == offset) {
        System.out.println("Found in cache:" + offset);
        try {
          SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
          return Optional.of(
              SkyLogConsumerRecord.of(
                  record.topic(), record.partition(), record.offset(), skyLogRecord.getPayloads()));
        } catch (IOException e) {
          LOGGER.error("Deserialization failed at offset {} from cache", offset, e);
          return Optional.empty();
        }
      }
    }
    // If not found in cache, poll the main cloud reader
    List<ConsumerRecord<String, byte[]>> polled = logReaders.get(mainCloud).readAtOffset(offset);
    cachedFetchedRecords.clear();
    cachedFetchedRecords.addAll(polled);
    System.out.println("Polled " + polled.size() + " records from main cloud for offset " + offset);

    for (ConsumerRecord<String, byte[]> record : polled) {
      System.out.println("Polled record offset: " + record.offset());
      if (record.offset() == offset) {
        delayedRecords++;
        System.out.println("Had to fetch it from main Cloud");
        try {
          SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
          return Optional.of(
              SkyLogConsumerRecord.of(
                  record.topic(), record.partition(), record.offset(), skyLogRecord.getPayloads()));
        } catch (IOException e) {
          LOGGER.error("Deserialization failed at offset {}", offset, e);
          return Optional.empty();
        }
      }
    }
    LOGGER.warn("No record found at offset {} after polling and caching", offset);
    return Optional.empty();
  }

  private List<SkyLogOrderRef> readOrderRefs(int limit, int offset) {
    return
        StreamSupport.stream(orderReader.read(limit, offset).spliterator(), false)
            .flatMap(
                record -> {
                  try {
                    SkyLogOrderRefBatch batch = SkyLogOrderRefBatch.deserialize(record.value());
                    return Arrays.stream(batch.getOrderRefs());
                  } catch (IOException e) {
                    throw new RuntimeException("Failed to deserialize order batch", e);
                  }
                })
            .filter(orderRef -> {
              // Drop order refs already seen (an OrderReplicator restarted from its checkpoint
              // replays a few). Refs are appended in home-log order, so their home offset is the
              // dedup key; a client's sequence numbers need not appear in increasing order.
              if (orderRef.getOffset() <= maxOrderRefOffset) {
                return false;
              }
              maxOrderRefOffset = orderRef.getOffset();
              return true;
            })
            .takeWhile(orderRef -> {
              shouldSwitchBack = orderRef.isAdmin();
              if (shouldSwitchBack) {
                LOGGER.info("Received admin order ref {}, will switch back to main cloud", orderRef);
                switchBackOffset = orderRef.getOffset();
              }
              return !shouldSwitchBack;
            })
            .collect(Collectors.toList());
  }

  public Iterable<SkyLogConsumerRecord> read(int limit, int offset) {
    if (Objects.equals(currentCloud, mainCloud)) {
      return readMainCloud(limit, offset);
    }

    if ("data".equals(mode)) {
      return readDataStream(limit, offset);
    }

    LogReader<ConsumerRecord<String, byte[]>> logReader = logReaders.get(currentCloud);
    if (logReader == null) {
      return readMainCloud(limit, offset);  // no stream in current cloud
    }
    LOGGER.debug("Read from replica cloud");
    List<SkyLogConsumerRecord> results = new ArrayList<>();
    readUnorderedDataRecords(logReader, limit, offset);

    // Add new order infos from current read to pending list
    List<SkyLogOrderRef> newOrderRefs = readOrderRefs(limit, offset);

    pendingOrderRefs.addAll(newOrderRefs);

    // Optional (-Dskylog.reader.remoteFallback=true; used by the Fig 13b experiment): if the order stream
    // stays empty for a few polls (e.g. the order replicator is down), read the next records
    // directly from the home cloud instead of stalling.
    if (REMOTE_FALLBACK && pendingOrderRefs.isEmpty()) {
      int emptyPolls = 3;
      while (pendingOrderRefs.isEmpty() && emptyPolls-- > 0) {
        pendingOrderRefs.addAll(readOrderRefs(limit, offset));
      }
      if (pendingOrderRefs.isEmpty()) {
        long next = Math.max(maxOrderRefOffset, -1L) + 1;
        LOGGER.info("no new OrderRef, read data records at main cloud offset {}", next);
        for (ConsumerRecord<String, byte[]> record : logReaders.get(mainCloud).readAtOffset(next)) {
          try {
            SkyLogRecord skyLogRecord = SkyLogRecord.deserialize(record.value());
            results.add(SkyLogConsumerRecord.of(
                record.topic(), record.partition(), record.offset(), skyLogRecord.getPayloads()));
            maxOrderRefOffset = Math.max(maxOrderRefOffset, record.offset());
            unorderedRecords.remove(
                SkyLogOrderInfo.of(skyLogRecord.getClientId(), skyLogRecord.getClientSeq()));
          } catch (IOException e) {
            LOGGER.error("Deserialization failed at offset {} from main cloud", record.offset(), e);
          }
        }
        return results;
      }
    }

    // Process pending order infos in order until we hit a missing record
    while (!pendingOrderRefs.isEmpty()) {
      SkyLogOrderInfo orderInfo = pendingOrderRefs.peekFirst().getOrderInfo();
      long recordOffset = pendingOrderRefs.peekFirst().getOffset();
      if (unorderedRecords.containsKey(orderInfo)) {
        SkyLogConsumerRecord record = unorderedRecords.remove(orderInfo);
        record.setOffset(recordOffset);
        results.add(record);
        pendingOrderRefs.removeFirst();
      } else {
        // If this is the same first pending order as last read, no progress made
        if (orderInfo.equals(nextPendingOrderInfo)) {
          // Read data records a few times more to see if we get the delayed record in this iteration
          // tune this parameter so we won't fetch from remote too early
          // todo: automatic adjust this value at runtime
          // Keep polling the local data stream until the record shows up (it is usually just a
          // little behind the order stream) before falling back to a remote fetch. Stop early
          // once a later record of the same client has arrived: per-client order is preserved,
          // so the missing one will not come locally.
          int retry = 100;
          while (!unorderedRecords.containsKey(orderInfo) && retry > 0
              && (maxSeqPerCli.get(orderInfo.getClientId()) == null
                  || maxSeqPerCli.get(orderInfo.getClientId()) < orderInfo.getClientSeq())) {
            readUnorderedDataRecords(logReader, limit, offset);
            retry--;
          }
          if (unorderedRecords.containsKey(orderInfo)) {
            SkyLogConsumerRecord record = unorderedRecords.remove(orderInfo);
            record.setOffset(recordOffset);
            results.add(record);
            pendingOrderRefs.removeFirst();
          } else {
            LOGGER.info("looking for seq {} of client {} at offset {}, current max seq {}",
                orderInfo.getClientSeq(), orderInfo.getClientId(), recordOffset, maxSeqPerCli.get(orderInfo.getClientId()));
            Optional<SkyLogConsumerRecord> recovered = fetchMainAtOffset(recordOffset);
            results.add(recovered.orElseGet(() -> SkyLogConsumerRecord.of("", -1, -1, null)));
            pendingOrderRefs.removeFirst();
          }

        } else {
          break;
        }
      }
    }

    // Drain: while order refs are pending and the local data stream still yields records, keep
    // reading so a burst of order refs is delivered in this call rather than one read later.
    while (!pendingOrderRefs.isEmpty()) {
      int sizeBefore = unorderedRecords.size();
      readUnorderedDataRecords(logReader, limit, offset);
      if (unorderedRecords.size() == sizeBefore) break;

      while (!pendingOrderRefs.isEmpty()) {
        SkyLogOrderInfo orderInfo = pendingOrderRefs.peekFirst().getOrderInfo();
        long recordOffset = pendingOrderRefs.peekFirst().getOffset();
        if (unorderedRecords.containsKey(orderInfo)) {
          SkyLogConsumerRecord record = unorderedRecords.remove(orderInfo);
          record.setOffset(recordOffset);
          results.add(record);
          pendingOrderRefs.removeFirst();
        } else {
          break;
        }
      }
    }

    // Update last first pending order info for next read
    nextPendingOrderInfo =
        pendingOrderRefs.isEmpty() ? null : pendingOrderRefs.peekFirst().getOrderInfo();

    if (shouldSwitchBack) {
      if (!pendingOrderRefs.isEmpty()) {
        switchBackOffset = pendingOrderRefs.peekFirst().getOffset();
      }
      logReaders.get(mainCloud).seek(switchBackOffset);
      logReaders.remove(currentCloud);
      LOGGER.info("Switching back to main cloud {} at offset {}", mainCloud, switchBackOffset);
      shouldSwitchBack = false;
      shouldSwitch = false;
    }

    return results;
  }

  public void printStat() {
    System.out.println(String.format("totalDataRecords: %d", totalDataRecords));
    System.out.println(String.format("totalBatches: %d", totalBatches));
    System.out.println(String.format("From Main Cloud: %d", delayedRecords));
  }

  public static String getOrderStreamId(String streamId) {
    return streamId + ORDER_STREAM_SUFFIX;
  }

  public static String getWatermarkStreamId(String streamId) {
    return streamId + WATERMK_STREAM_SUFFIX;
  }

  private boolean handleSpecialRecord(long offset, SkyLogRecord.Type type) {
    if (type.equals(SkyLogRecord.Type.D) && currentCloud.equals(mainCloud)) return false;  // should not switch if its' already in main cloud
    if (type.equals(SkyLogRecord.Type.D) && "order".equals(mode) && logReaders.containsKey(currentCloud)) {
      // A second D for a DUP we already switched on (e.g. re-appended by a resumed controller):
      // stay switched instead of resetting shouldSwitch through the "reader exists" path below.
      LOGGER.info("Ignoring duplicate Type D record at offset {} (already reading from {})", offset, currentCloud);
      return true;
    }

    LOGGER.info("Handling Type {} record at offset {}", type, offset);
    Map<String, Object> configuration = configurationStore.get(offset);
    if (configuration != null) {
      return addReaderForNewConfiguration(configuration, type);
    } else {
      int retry = 5;
      try {
        while (retry > 0) {
          configuration = configurationStore.get(offset);
          if (configuration != null) {
            return addReaderForNewConfiguration(configuration, type);
          } else {
            Thread.sleep(500);
          }
          retry--;
        }
        LOGGER.info("No new configuration found at offset {}", offset);
        // todo: proactive fetch from zookeeper
      } catch (Exception e) {
        LOGGER.error("Error while handling Type {} record at offset {}", type, offset, e);
      }
    }
    return false;
  }

  private boolean addReaderForNewConfiguration(Map<String, Object> configuration, SkyLogRecord.Type type) {
    String targetCloud;
    if (type.equals(SkyLogRecord.Type.D)) {
      targetCloud = currentCloud;
    } else {
      targetCloud = findMainCloud(configuration);
    }
    LOGGER.info("Adding reader for new configuration at cloud {}", targetCloud);
    if (type.equals(SkyLogRecord.Type.B) || configuration.containsKey(targetCloud)) {
      // Get properties for target cloud and create reader if it doesn't exist
      if (!logReaders.containsKey(targetCloud)) {
        @SuppressWarnings("unchecked")
        Map<String, Object> cloudInfo = (Map<String, Object>) configuration.get(targetCloud);
        @SuppressWarnings("unchecked")
        Map<String, Object> propsMap = (Map<String, Object>) cloudInfo.get("properties");
        Properties props = new Properties();
        if (propsMap != null) {
          propsMap.forEach((key, value) -> props.setProperty(key, value.toString()));
        }

        logReaders.put(targetCloud, LogReader.createReader(props.getProperty("log_type"), streamId, 0, props));
        if (type.equals(SkyLogRecord.Type.D)) {
          orderReader = LogReader.createReader(props.getProperty("log_type"), SkyLogReader.getOrderStreamId(streamId), 0,
              props);
        } else if (type.equals(SkyLogRecord.Type.B)) {
          mainCloud = targetCloud;
          logReaders.entrySet().removeIf(reader -> !reader.getKey().equals(mainCloud));  // todo: may keep the old reader for reading old entries
        }
        LOGGER.info("Created new reader for {} on stream {} from configuration, current readers {}", targetCloud, streamId, logReaders.keySet());
        return true;
      } else {
        LOGGER.warn("This should not happen");
      }
    } else {
      LOGGER.info("No configuration found for current cloud {}", targetCloud);
    }
    return false;
  }

  private String findMainCloud(Map<String, Object> configuration) {
    for (Map.Entry<String, Object> entry : configuration.entrySet()) {
      String cloudName = entry.getKey();
      Object cloudInfoObj = entry.getValue();
      if (cloudInfoObj instanceof Map) {
        @SuppressWarnings("unchecked")
        Map<String, Object> cloudInfo = (Map<String, Object>) cloudInfoObj;
        Object isMainObj = cloudInfo.get("is_main");
        if (isMainObj != null && "true".equals(isMainObj.toString())) {
          return cloudName;
        }
      }
    }
    return null;
  }
  
  private void initializeConfigurationWatcher(String zookeeperConnect) {
    try {
      curatorClient = CuratorFrameworkFactory.newClient(
          zookeeperConnect,
          new ExponentialBackoffRetry(1000, 3)
      );
      
      curatorClient.start();
      curatorClient.blockUntilConnected();
      
      String configPath = ZooKeeperPaths.getStreamConfigurationsPath(streamId);
      
      // Check if the configurations path exists
      if (curatorClient.checkExists().forPath(configPath) == null) {
        LOGGER.warn("Configuration path {} does not exist. Cannot set up watcher", configPath);
        return;
      }
      
      // Set up CuratorCache to watch changes on the configurations path
      configurationCache = CuratorCache.build(curatorClient, configPath);
      configurationCache.listenable().addListener(new CuratorCacheListener() {
        @Override
        public void event(Type type, ChildData oldData, ChildData data) {
          handleConfigurationChange(type, oldData, data);
        }
      });
      
      configurationCache.start();
      
      // Load existing configurations into cache
      loadExistingConfigurations(configPath);
      
      LOGGER.info("Configuration path watcher initialized for stream {}", streamId);
    } catch (Exception e) {
      LOGGER.error("Failed to initialize configuration path watcher for stream {}", streamId, e);
    }
  }
  
  private void loadExistingConfigurations(String configPath) {
    try {
      List<String> children = curatorClient.getChildren().forPath(configPath);
      for (String child : children) {
        try {
          long startOffset = Long.parseLong(child);
          String childPath = configPath + "/" + child;
          byte[] configData = curatorClient.getData().forPath(childPath);
          
          if (loadConfigurationFromData(startOffset, configData)) {
            LOGGER.debug("Loaded existing configuration for offset {} on stream {}", startOffset, streamId);
          }
        } catch (NumberFormatException e) {
          LOGGER.warn("Invalid offset format in existing configuration: {}", child);
        } catch (Exception e) {
          LOGGER.error("Error loading existing configuration: {}", child, e);
        }
      }
      LOGGER.info("Loaded {} existing configurations for stream {}", configurationStore.size(), streamId);
    } catch (Exception e) {
      LOGGER.error("Error loading existing configurations for stream {}", streamId, e);
    }
  }
  
  private boolean loadConfigurationFromData(long startOffset, byte[] configData) {
    try {
      if (configData != null && configData.length > 0) {
        String yamlData = new String(configData);
        Yaml yaml = new Yaml();
        @SuppressWarnings("unchecked")
        Map<String, Object> configuration = (Map<String, Object>) yaml.load(yamlData);
        
        // Add to ordered cache
        configurationStore.put(startOffset, configuration);
        return true;
      }
      return false;
    } catch (Exception e) {
      LOGGER.error("Error parsing configuration data for offset {}", startOffset, e);
      return false;
    }
  }
  
  private void handleConfigurationChange(CuratorCacheListener.Type type, ChildData oldData, ChildData data) {
    try {
      if (type == CuratorCacheListener.Type.NODE_CREATED && data != null) {
        String nodePath = data.getPath();
        String configPath = ZooKeeperPaths.getStreamConfigurationsPath(streamId);
        
        if (nodePath.startsWith(configPath + "/")) {
          String offsetStr = nodePath.substring(configPath.length() + 1);
          try {
            long startOffset = Long.parseLong(offsetStr);
            if (loadConfigurationFromData(startOffset, data.getData())) {
              LOGGER.info("Added configuration to cache for offset {} on stream {}", startOffset, streamId);
            }
          } catch (NumberFormatException e) {
            LOGGER.warn("Invalid offset format in configuration path: {}", offsetStr);
          }
        }
      }

      LOGGER.debug("Configuration change handled: type={}, path={}", type, data != null ? data.getPath() : "null");
    } catch (Exception e) {
      LOGGER.error("Error handling configuration change for stream {}", streamId, e);
    }
  }
  
  public void close() {
    // Close configuration cache
    if (configurationCache != null) {
      configurationCache.close();
    }
    
    // Close Curator client
    if (curatorClient != null) {
      curatorClient.close();
      LOGGER.info("Curator client closed for stream {}", streamId);
    }
    
    // Close log readers
    if (logReaders != null) {
      logReaders.values().forEach(reader -> {
        reader.close();
      });
    }
    
    if (orderReader != null) {
      orderReader.close();
    }
    
    LOGGER.info("SkyLogReader closed for stream {}", streamId);
  }
}
