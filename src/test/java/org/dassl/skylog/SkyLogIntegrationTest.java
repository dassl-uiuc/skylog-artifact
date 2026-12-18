package org.dassl.skylog;

import org.dassl.skylog.client.SkyLogAppender;
import org.dassl.skylog.client.SkyLogReader;
import org.dassl.skylog.replicator.OrderReplicator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class SkyLogIntegrationTest {
    final String TOPIC = "test";
    final String ORDER_TOPIC = SkyLogReader.getOrderStreamId(TOPIC);
    EmbeddedKafkaBroker embeddedKafkaMain;
    EmbeddedKafkaBroker embeddedKafkaRep;
    SkyLogAppender appender;
    OrderReplicator replicator;
    SkyLogReader reader;

    @BeforeEach
    void setUp() {
        embeddedKafkaMain = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        embeddedKafkaRep = new EmbeddedKafkaKraftBroker(1, 1, TOPIC, ORDER_TOPIC);
        embeddedKafkaMain.afterPropertiesSet();
        embeddedKafkaRep.afterPropertiesSet();

        // set up appender
        Properties producerPropMain = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafkaMain));
        producerPropMain.setProperty("log_type", "kafka");
        producerPropMain.setProperty("is_main", Boolean.toString(true));
        SetProperties.setKafkaProperties(producerPropMain);

        Properties producerPropRep = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafkaRep));
        producerPropRep.setProperty("log_type", "kafka");
        producerPropRep.setProperty("is_main", Boolean.toString(false));
        SetProperties.setKafkaProperties(producerPropRep);

        Map<String, Properties> cloudProps = new HashMap<>();
        cloudProps.put("cloud1", producerPropMain);
        cloudProps.put("cloud2", producerPropRep);
        appender = new SkyLogAppender(TOPIC, 0, cloudProps, "order"); 

        // set up replicator
        replicator = new OrderReplicator(TOPIC, ORDER_TOPIC, 0, 0, cloudProps);

        // set up reader
        reader = new SkyLogReader(TOPIC, 0, "cloud2", cloudProps, "order"); 
    }

    @AfterEach
    void tearDown() {
        if (embeddedKafkaMain != null) {
            embeddedKafkaMain.destroy();
        }
        if (embeddedKafkaRep != null) {
            embeddedKafkaRep.destroy();
        }
    }

    @Test
    public void testSkyLogIntegration() {
        IntStream.range(0, 10).forEach(i -> assertDoesNotThrow(() -> appender.send(String.format("test%d", 42 + i).getBytes()).get()));

        assertDoesNotThrow(() -> replicator.runOnce());

        AtomicInteger i = new AtomicInteger(0);

        for (SkyLogConsumerRecord record : reader.read(0, 0)) {
            assertDoesNotThrow(() -> assertEquals(String.format("test%d", 42 + i.getAndIncrement()), new String(record.getPayloads(), StandardCharsets.UTF_8)));
        }

        assertDoesNotThrow(() -> Thread.sleep(100));

        assertEquals(10, i.get());
    }
}
