package org.dassl.skylog.replicator;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.dassl.skylog.*;
import org.dassl.skylog.client.LogAppender;
import org.dassl.skylog.client.LogReader;
import org.dassl.skylog.client.SkyLogAppender;
import org.dassl.skylog.client.SkyLogReader;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class OrderReplicatorTest {
    final String TOPIC = "test";
    final String ORDER_TOPIC = SkyLogReader.getOrderStreamId(TOPIC);
    EmbeddedKafkaBroker embeddedKafka;
    SkyLogAppender appender;
    LogAppender adminAppender;
    OrderReplicator replicator;
    LogReader<ConsumerRecord<String, byte[]>> orderReader;

    @BeforeEach
    public void setUp() {
        embeddedKafka = new EmbeddedKafkaKraftBroker(1, 1, TOPIC, ORDER_TOPIC);
        embeddedKafka.afterPropertiesSet();

        Properties producerProp = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafka));
        producerProp.setProperty("log_type", "kafka");
        producerProp.setProperty("is_main", Boolean.toString(true));
        SetProperties.setKafkaProperties(producerProp);
        Map<String, Properties> appenderProps = new HashMap<>();
        appenderProps.put("cloud1", producerProp);
        appender = new SkyLogAppender(TOPIC, 0, appenderProps, "order");
        adminAppender = LogAppender.createAppender("kafka", TOPIC, 0, producerProp);

        Properties replicatorProp = (Properties) producerProp.clone();
        replicatorProp.setProperty("is_main", Boolean.toString(false));
        Map<String, Properties> replicatorProps = new HashMap<>();
        replicatorProps.put("cloud1", producerProp);
        replicatorProps.put("cloud2", replicatorProp);
        replicator = new OrderReplicator(TOPIC, ORDER_TOPIC, 0, 0, replicatorProps);

        orderReader = LogReader.createReader(
                "kafka",
                ORDER_TOPIC,
                0,
                PropertiesUtils.fromMap(KafkaTestUtils.consumerProps("testGroup", "false", embeddedKafka))
        );
    }

    @AfterEach
    public void tearDown() {
        if (embeddedKafka != null) {
            embeddedKafka.destroy();
        }
    }

    @Test
    public void testOrderReplicator() {
        IntStream.range(0, 10).forEachOrdered(i -> assertDoesNotThrow(() -> appender.send("test".getBytes()).get()));

        assertDoesNotThrow(() -> replicator.runOnce());

        orderReader.read(0, 0).forEach(record -> {
            assertDoesNotThrow(() -> {
                SkyLogOrderRefBatch batch = SkyLogOrderRefBatch.deserialize(record.value());
                assertEquals(10, batch.getOrderRefs().length);
                
                for (int i = 0; i < 10; i++) {
                    SkyLogOrderRef orderRef = batch.getOrderRefs()[i];
                    assertEquals(appender.getClientId(), orderRef.getOrderInfo().getClientId());
                    assertEquals(i, orderRef.getOrderInfo().getClientSeq());
                }
            });
        });
    }

    @Test
    public void testOrderReplicatorDuringCollapse() {
        IntStream.range(0, 5).forEachOrdered(i -> assertDoesNotThrow(() -> appender.send("test".getBytes()).get()));

        assertDoesNotThrow(() -> {
            SkyLogRecord syncRecord = SkyLogRecord.of("ADMIN", -1L, SkyLogRecord.Type.E, new byte[0]);
            byte[] recordData = syncRecord.serialize();
            adminAppender.send(recordData).get();
        });

        IntStream.range(0, 5).forEachOrdered(i -> assertDoesNotThrow(() -> appender.send("test".getBytes()).get()));

        replicator.runOnce();

        orderReader.read(0, 0).forEach(record -> {
            assertDoesNotThrow(() -> {
                SkyLogOrderRefBatch batch = SkyLogOrderRefBatch.deserialize(record.value());
                assertEquals(6, batch.getOrderRefs().length);
                
                for (int i = 0; i < 5; i++) {
                    SkyLogOrderRef orderRef = batch.getOrderRefs()[i];
                    assertEquals(appender.getClientId(), orderRef.getOrderInfo().getClientId());
                    assertEquals(i, orderRef.getOrderInfo().getClientSeq());
                }
                
                assertTrue(batch.getOrderRefs()[5].isAdmin());
            });
        });
    }

    @Test
    public void testFixedBatchSizeWithFlush() throws Exception {
        replicator.setBatchSize(4);
        IntStream.range(0, 10).forEachOrdered(i -> assertDoesNotThrow(() -> appender.send("test".getBytes()).get()));

        // First pass: two full batches go out, two refs wait for more or for the flush timeout.
        long deadline = System.currentTimeMillis() + 10000;
        java.util.List<Integer> sizes = new java.util.ArrayList<>();
        while (sizes.stream().mapToInt(Integer::intValue).sum() < 10 && System.currentTimeMillis() < deadline) {
            replicator.runOnce();
            Thread.sleep(50);
            orderReader.read(0, 0).forEach(record -> assertDoesNotThrow(() ->
                sizes.add(SkyLogOrderRefBatch.deserialize(record.value()).getOrderRefs().length)));
        }
        assertEquals(java.util.List.of(4, 4, 2), sizes);
        assertTrue(java.nio.file.Files.exists(java.nio.file.Paths.get(OrderReplicator.CHECKPOINT_FILE)));
    }
}
