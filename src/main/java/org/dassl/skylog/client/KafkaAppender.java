package org.dassl.skylog.client;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.CompletableFuture;


public class KafkaAppender implements LogAppender {
    private final KafkaProducer<String, byte[]> producer;
    private String topic;
    private int partition;

    public KafkaAppender(String streamId, int shardId, Properties prop) {
        producer = new KafkaProducer<>(
                prop,
                new StringSerializer(),
                new ByteArraySerializer());
        topic = streamId;
        partition = shardId;
    }

    @Override
    public CompletableFuture<Long> send(byte[] bytes) throws RuntimeException {
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(this.topic, this.partition, "key", bytes);  // todo: key?
        CompletableFuture<Long> future = new CompletableFuture<>();
        
        producer.send(record, (metadata, exception) -> {
            if (exception != null) {
                future.completeExceptionally(exception);
            } else {
                future.complete(metadata.offset());
            }
        });
        return future;
    }
    static {
        LogAppender.register("kafka", KafkaAppender::new);
    }
    public void close() {
        producer.close();
    }
}
