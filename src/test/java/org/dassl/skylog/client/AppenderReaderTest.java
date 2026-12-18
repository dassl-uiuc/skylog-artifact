package org.dassl.skylog.client;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.dassl.skylog.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class AppenderReaderTest {
    final String TOPIC = "test";
    EmbeddedKafkaBroker embeddedKafka;
    SkyLogAppender appender;

    @BeforeEach
    public void startKafka() {
        embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        embeddedKafka.afterPropertiesSet();

        Properties producerProp = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafka));
        producerProp.setProperty("log_type", "kafka");
        producerProp.setProperty("is_main", Boolean.toString(true));
        SetProperties.setKafkaProperties(producerProp);
        Map<String, Properties> props = new HashMap<>();

        props.put("cloud1", producerProp);
        appender = new SkyLogAppender(TOPIC, 0, props, "order"); 
    }

    @AfterEach
    void stopKafka() {
        if (embeddedKafka != null) {
            embeddedKafka.destroy();
        }
    }

    @Test
    void testSkyLogAppend() {
        assertDoesNotThrow(() -> appender.send("test42".getBytes()).get());

        Properties consumerProp = PropertiesUtils.fromMap(KafkaTestUtils.consumerProps("testGroup", "false", embeddedKafka));
        Consumer<String, byte[]> consumer = new KafkaConsumer<>(
                consumerProp,
                new StringDeserializer(),
                new ByteArrayDeserializer());
        consumer.subscribe(Collections.singletonList(TOPIC));
        ConsumerRecord<String, byte[]> record = KafkaTestUtils.getSingleRecord(consumer, TOPIC);

        assertDoesNotThrow(() -> assertEquals("test42", new String(SkyLogRecord.extractPayloads(record.value()), StandardCharsets.UTF_8)));
    }

    private SkyLogReader createReaderOnMain(Boolean isMain) {
        Properties consumerProp = PropertiesUtils.fromMap(KafkaTestUtils.consumerProps("testGroup", "false", embeddedKafka));
        consumerProp.setProperty("log_type", "kafka");
        consumerProp.setProperty("is_main", isMain.toString());
        SetProperties.setKafkaProperties(consumerProp);
        Map<String, Properties> props = new HashMap<>();
        props.put("cloud1", consumerProp);
        if (!isMain) {
            Properties fakeMainProps = (Properties) consumerProp.clone();
            fakeMainProps.setProperty("is_main", Boolean.toString(true));
            props.put("cloud2", fakeMainProps);
        }
        return new SkyLogReader(TOPIC, 0, "cloud1", props, "order"); 
    }

    private LogAppender createOrderAppender() {
        embeddedKafka.addTopics(SkyLogReader.getOrderStreamId(TOPIC));
        return LogAppender.createAppender(
                "kafka",
                SkyLogReader.getOrderStreamId(TOPIC),
                0,
                PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafka))
        );
    }

    @Test
    public void testSkyLogRead() {
        IntStream.range(0, 10).forEachOrdered(i -> assertDoesNotThrow(() -> appender.send(String.format("test%d", 42 + i).getBytes()).get()));

        SkyLogReader reader = createReaderOnMain(true);

        AtomicInteger i = new AtomicInteger(0);
        for (SkyLogConsumerRecord record : reader.read(0, 0)) {
            assertEquals(String.format("test%d", 42 + i.getAndIncrement()), new String(record.getPayloads(), StandardCharsets.UTF_8));
        }
        assertEquals(10, i.get());
    }

    @Test
    public void testSkyLogReadNotMain() {
        LogAppender orderAppender = createOrderAppender();

        SkyLogOrderRef[] orderRefs = new SkyLogOrderRef[10];
        IntStream.range(0, 10).forEachOrdered(i -> {
            assertDoesNotThrow(() -> appender.send(String.format("test%d", 42 + i).getBytes()).get());
            orderRefs[i] = SkyLogOrderRef.of(SkyLogOrderInfo.of(appender.getClientId(), i + 1), i);
        });
        assertDoesNotThrow(() -> orderAppender.send(SkyLogOrderRefBatch.of(orderRefs).serialize()));

        SkyLogReader reader = createReaderOnMain(false);

        AtomicInteger i = new AtomicInteger(0);
        for (SkyLogConsumerRecord record : reader.read(0, 0)) {
            assertEquals(String.format("test%d", 42 + i.getAndIncrement()), new String(record.getPayloads(), StandardCharsets.UTF_8));
        }
        assertEquals(10, i.get());
    }

    @Test
    public void testSkyLogReadNotMainUnordered() {
        LogAppender orderAppender = createOrderAppender();
        int[] cliSequences = {0, 1, 2, 3, 5, 4, 6, 7, 8, 9}; // 5 and 4 unordered
        SkyLogOrderRef[] orderRefs = new SkyLogOrderRef[10];
        IntStream.range(0, 10).forEachOrdered(i -> {
            assertDoesNotThrow(() -> appender.send(String.format("test%d", 42 + i).getBytes()).get());
            orderRefs[i] = SkyLogOrderRef.of(SkyLogOrderInfo.of(appender.getClientId(), cliSequences[i] + 1), i);
        });
        assertDoesNotThrow(() -> orderAppender.send(SkyLogOrderRefBatch.of(orderRefs).serialize()));

        SkyLogReader reader = createReaderOnMain(false);

        AtomicInteger i = new AtomicInteger(0);
        for (SkyLogConsumerRecord record : reader.read(0, 0)) {
            assertEquals(String.format("test%d", 42 + cliSequences[i.getAndIncrement()]), new String(record.getPayloads(), StandardCharsets.UTF_8));
        }
        assertEquals(10, i.get());
    }
}
