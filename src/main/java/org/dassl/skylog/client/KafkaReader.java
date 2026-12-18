package org.dassl.skylog.client;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

public class KafkaReader implements LogReader<ConsumerRecord<String, byte[]>> {
  public static final String PROP_KAFKA_POLL_TIMEOUT_MS = "log.kafka.poll.timeout.ms";

  private final KafkaConsumer<String, byte[]> consumer;
  private String topic;
  private int partition;
  private long pollTimeoutMs;
  private TopicPartition topicPartition;

  public KafkaReader(String streamId, int shardId, Properties prop) {
    consumer = new KafkaConsumer<>(prop, new StringDeserializer(), new ByteArrayDeserializer());
    topic = streamId;
    partition = shardId;
    pollTimeoutMs = Long.parseLong(prop.getProperty(PROP_KAFKA_POLL_TIMEOUT_MS, "100"));

    topicPartition = new TopicPartition(topic, partition);
    consumer.assign(Collections.singletonList(topicPartition));
    LOGGER.info("KafkaClient init success");
  }

  @Override
  public Iterable<ConsumerRecord<String, byte[]>> read(int limit, int offset)
      throws RuntimeException {
    return consumer.poll(Duration.ofMillis(pollTimeoutMs));
  }

  @Override
  public List<ConsumerRecord<String, byte[]>> readAtOffset(long offset) {
    consumer.seek(topicPartition, Math.max(0, offset));
    List<ConsumerRecord<String, byte[]>> allPolledRecords = new ArrayList<>();
    int attempts = 0;
    while (true) {
      attempts++;
      var records = consumer.poll(Duration.ofMillis(3000));
      for (ConsumerRecord<String, byte[]> record : records) {
        allPolledRecords.add(record);
      }
      for (ConsumerRecord<String, byte[]> r : records) {
        if (r.offset() == offset) {
          return allPolledRecords;
        }
      }
      if (attempts >= 10) {
        LOGGER.warn("Gave up after 10 attempts to fetch offset {}, read {}, start offset {}", offset, allPolledRecords.size(), allPolledRecords.isEmpty() ? -1 : allPolledRecords.get(0).offset());
        return allPolledRecords;
      }
    }
  }

  @Override
  public void seek(long offset) {
    consumer.seek(topicPartition, offset);
  }

  @Override
  public long getTail() {
    consumer.seekToEnd(Collections.singletonList(topicPartition));
    return consumer.position(topicPartition);
  }

  @Override
  public void setStreamShard(String streamId, int shardId) {
    this.topic = streamId;
    this.partition = shardId;
  }

  @Override
  public void close() {
    consumer.close();
  }

  static {
    LogReader.register("kafka", KafkaReader::new);
  }
}
