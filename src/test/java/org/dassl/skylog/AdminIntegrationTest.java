package org.dassl.skylog;

import org.apache.curator.test.TestingServer;
import org.dassl.skylog.broker.SkyLogAdmin;
import org.dassl.skylog.client.SkyLogAppender;
import org.dassl.skylog.client.SkyLogReader;
import org.dassl.skylog.replicator.OrderReplicator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class AdminIntegrationTest {
    final String CLOUD1 = "cloud1";
    final String CLOUD2 = "cloud2";
    final String TOPIC = "topic";

    EmbeddedKafkaBroker kafkaMain;
    EmbeddedKafkaBroker kafkaRep;
    TestingServer zkServer;
    SkyLogAdmin admin;
    SkyLogAppender appender;
    SkyLogReader reader;
    OrderReplicator replicator;
    Map<String, Properties> props = new HashMap<>();

    @BeforeEach
    void setUp() {
        kafkaMain = new EmbeddedKafkaKraftBroker(1, 1);
        kafkaRep = new EmbeddedKafkaKraftBroker(1, 1);
        kafkaMain.afterPropertiesSet();
        kafkaRep.afterPropertiesSet();

        assertDoesNotThrow(() -> {
            zkServer = new TestingServer(true);
            zkServer.start();
        });

        Properties propMain = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(kafkaMain));
        Properties propRep = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(kafkaRep));
        propMain.setProperty("log_type", "kafka");
        propMain.setProperty("is_main", "true");
        SetProperties.setKafkaProperties(propMain);
        propRep.setProperty("log_type", "kafka");
        propRep.setProperty("is_main", "false");
        SetProperties.setKafkaProperties(propRep);

        props.put(CLOUD1, propMain);
        props.put(CLOUD2, propRep);

        Properties otherProp = new Properties();
        otherProp.setProperty("zookeeper.connect", zkServer.getConnectString());
        props.put("other", otherProp);

        admin = new SkyLogAdmin(props);

        assertTrue(admin.createStream(CLOUD1, TOPIC, 1, (short) 1, true, false));

        Map<String, Properties> clientProps = new HashMap<>();
        clientProps.put(CLOUD1, propMain);
        clientProps.put("other", otherProp);
        appender = new SkyLogAppender(TOPIC, 0, clientProps);

        reader = new SkyLogReader(TOPIC, 0, CLOUD2, clientProps);
    }

    @AfterEach
    void tearDown() {
        reader.close();
        appender.close();
        admin.close();

        assertDoesNotThrow(() -> {zkServer.stop();});

        kafkaMain.destroy();
        kafkaRep.destroy();
    }

    @Test
    public void testDupIntegration() {
        IntStream.range(0, 10).forEach(i -> {
            byte[] payload = String.format("message-%d", i).getBytes();
            assertDoesNotThrow(() -> {
                appender.send(payload).get();
            });
        });

        assertTrue(admin.dupStream(CLOUD1, CLOUD2, TOPIC, 1, true));
        assertTrue(admin.listStreams(CLOUD2).contains(TOPIC));
        assertTrue(admin.listStreams(CLOUD2).contains(SkyLogReader.getOrderStreamId(TOPIC)));

        System.out.println("After dup");

        IntStream.range(10, 20).forEach(i -> {
            byte[] payload = String.format("message-%d", i).getBytes();
            assertDoesNotThrow(() -> {
                appender.send(payload).get();
            });
        });

        // manually trigger replication
        replicator = new OrderReplicator(TOPIC, SkyLogReader.getOrderStreamId(TOPIC), 0, 0, 11, props);
        replicator.runOnce();

        System.out.println("Order info replicated");

        // A single poll on a fresh consumer may return nothing yet; read until the expected
        // records arrived (or a deadline), checking order on the way.
        AtomicInteger cnt = new AtomicInteger(0);
        readUntil(cnt, 10);
        assertEquals(10, cnt.get());

        readUntil(cnt, 20);
        assertEquals(20, cnt.get());
    }

    @Test
    public void testMoveIntegration() {
        IntStream.range(0, 10).forEach(i -> {
            byte[] payload = String.format("message-%d", i).getBytes();
            assertDoesNotThrow(() -> {
                appender.send(payload).get();
            });
        });
        assertTrue(admin.moveStream(CLOUD1, CLOUD2, TOPIC, 1));
        assertTrue(admin.listStreams(CLOUD2).contains(TOPIC));
        IntStream.range(0, 10).forEach(i -> {
            byte[] payload = String.format("message-%d", i).getBytes();
            assertDoesNotThrow(() -> {
                appender.send(payload).get();
            });
        });
    }

    private void readUntil(AtomicInteger cnt, int target) {
        long deadline = System.currentTimeMillis() + 15000;
        while (cnt.get() < target && System.currentTimeMillis() < deadline) {
            reader.read(0, 0).forEach(record -> {
                assertEquals(String.format("message-%d", cnt.getAndIncrement()), new String(record.getPayloads()));
            });
        }
    }
}
