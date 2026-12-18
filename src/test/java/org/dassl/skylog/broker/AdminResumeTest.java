package org.dassl.skylog.broker;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.Watcher;
import org.dassl.skylog.PropertiesUtils;
import org.dassl.skylog.SkyLogRecord;
import org.dassl.skylog.client.LogAppender;
import org.dassl.skylog.client.SkyLogReader;
import org.dassl.skylog.utils.ZooKeeperPaths;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.yaml.snakeyaml.Yaml;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Controller-failure resume of a DUP (Fig 13a) and idempotent stream creation, against
 * embedded Kafka and an in-process ZooKeeper.
 */
public class AdminResumeTest {
    static final String TOPIC = "resume";
    static final String EXISTING = "existing";
    static final String CLOUD1 = "cloud1";
    static final String CLOUD2 = "cloud2";

    EmbeddedKafkaBroker kafka1;
    EmbeddedKafkaBroker kafka2;
    TestingServer zkServer;
    CuratorFramework zk;
    Map<String, Properties> props;
    final List<SkyLogAdmin> admins = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        kafka1 = new EmbeddedKafkaKraftBroker(1, 1, EXISTING);
        kafka1.afterPropertiesSet();
        kafka2 = new EmbeddedKafkaKraftBroker(1, 1);
        kafka2.afterPropertiesSet();
        zkServer = new TestingServer(true);
        zk = CuratorFrameworkFactory.newClient(zkServer.getConnectString(), new RetryOneTime(100));
        zk.start();

        Properties prop1 = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(kafka1));
        prop1.setProperty("log_type", "kafka");
        Properties prop2 = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(kafka2));
        prop2.setProperty("log_type", "kafka");
        props = new HashMap<>();
        props.put(CLOUD1, prop1);
        props.put(CLOUD2, prop2);
        Properties other = new Properties();
        other.setProperty("zookeeper.connect", zkServer.getConnectString());
        props.put("other", other);
    }

    @AfterEach
    void tearDown() throws Exception {
        for (SkyLogAdmin a : admins) {
            a.close();
        }
        zk.close();
        zkServer.close();
        kafka1.destroy();
        kafka2.destroy();
    }

    private SkyLogAdmin newAdmin() {
        SkyLogAdmin a = new SkyLogAdmin(props);
        admins.add(a);
        return a;
    }

    private String reconfigPath() {
        return ZooKeeperPaths.getStreamReconfigPath(TOPIC);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> readYaml(String path) throws Exception {
        return (Map<String, Object>) new Yaml().load(new String(zk.getData().forPath(path)));
    }

    /** Waits for the (asynchronously deleted) reconfig marker to disappear. */
    private void assertMarkerGone() throws Exception {
        long deadline = System.currentTimeMillis() + 5000;
        while (zk.checkExists().forPath(reconfigPath()) != null && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertNull(zk.checkExists().forPath(reconfigPath()), "reconfig marker should be removed once installed");
    }

    /** Returns the single DUP configuration offset (>= 0) and checks it lists both clouds with cloud1 main. */
    private long assertDupInstalled() throws Exception {
        String configPath = ZooKeeperPaths.getStreamConfigurationsPath(TOPIC);
        List<Long> dupOffsets = new ArrayList<>();
        for (String child : zk.getChildren().forPath(configPath)) {
            long off = Long.parseLong(child);
            if (off < 0) {
                continue;
            }
            dupOffsets.add(off);
            Map<String, Object> cfg = readYaml(configPath + "/" + child);
            assertTrue(cfg.containsKey(CLOUD1));
            assertTrue(cfg.containsKey(CLOUD2));
            assertEquals("true", ((Map<String, Object>) cfg.get(CLOUD1)).get("is_main"));
            assertEquals("false", ((Map<String, Object>) cfg.get(CLOUD2)).get("is_main"));
        }
        assertEquals(1, dupOffsets.size(), "exactly one DUP configuration expected, got " + dupOffsets);
        return dupOffsets.get(0);
    }

    private void seedMarker(String progress, long offset) throws Exception {
        String yaml = "operation: DUP\nsrcCloud: cloud1\ndstCloud: cloud2\nshardId: 0\n"
            + "startReplicator: false\norderBatchSize: 0\nprogress: " + progress + "\noffset: " + offset + "\n";
        zk.create().forPath(reconfigPath(), yaml.getBytes());
    }

    /** Stream on cloud1 with one appender that has already ACKed a DUP to cloud2. */
    private void prepareAckedStream(SkyLogAdmin a) throws Exception {
        assertTrue(a.createStream(CLOUD1, TOPIC, 1, (short) 1, true, false));
        assertTrue(a.createStream(CLOUD2, TOPIC, 1, (short) 1, false, false));
        assertTrue(a.createStream(CLOUD2, SkyLogReader.getOrderStreamId(TOPIC), 1, (short) 1, false, false));
        zk.setData().forPath(ZooKeeperPaths.getStreamAppendersPath(TOPIC),
            "operation: DUP\ncloudName: cloud2\nfromCloud: cloud1\n".getBytes());
        zk.create().forPath(ZooKeeperPaths.getAppenderPath(TOPIC, "a0"), "DUP_ACK:cloud2".getBytes());
    }

    @Test
    void topicExistsIsSuccess() {
        SkyLogAdmin a = newAdmin();
        assertTrue(a.listStreams(CLOUD1).contains(EXISTING));
        assertTrue(a.createStream(CLOUD1, EXISTING, 1, (short) 1, false, false));
        assertTrue(a.createStream(CLOUD1, EXISTING, 1, (short) 1, false, false));
    }

    @Test
    void resumeFromPropsWritten() throws Exception {
        SkyLogAdmin first = newAdmin();
        prepareAckedStream(first);
        seedMarker("PROPS_WRITTEN", -1);

        // A restarted controller resumes in its constructor.
        newAdmin();

        long dOffset = assertDupInstalled();
        assertTrue(dOffset >= 0);
        assertMarkerGone();
    }

    @Test
    void resumeFromDAppendingDoesNotAppendSecondD() throws Exception {
        SkyLogAdmin first = newAdmin();
        prepareAckedStream(first);
        // The dead controller had appended D but not recorded it.
        LogAppender appender = LogAppender.createAppender("kafka", TOPIC, 0, props.get(CLOUD1));
        long existingD;
        try {
            existingD = appender.send(SkyLogRecord.of("ADMIN", -1L, SkyLogRecord.Type.D, new byte[0]).serialize()).get();
        } finally {
            appender.close();
        }
        seedMarker("D_APPENDING", -1);

        newAdmin();

        assertEquals(existingD, assertDupInstalled(), "resume must reuse the D record already in the log");
        assertMarkerGone();
    }

    @Test
    void injectedFailureThenResume() throws Exception {
        SkyLogAdmin first = newAdmin();
        first.failureAction = () -> {
            throw new SkyLogAdmin.SimulatedControllerFailure();
        };
        assertTrue(first.createStream(CLOUD1, TOPIC, 1, (short) 1, true, false));

        String appendersDir = ZooKeeperPaths.getStreamAppendersPath(TOPIC);
        String appenderPath = ZooKeeperPaths.getAppenderPath(TOPIC, "a0");
        zk.create().forPath(appenderPath, new byte[0]);
        zk.getData().usingWatcher((Watcher) event -> {
            if (event.getType() == Watcher.Event.EventType.NodeDataChanged) {
                try {
                    zk.setData().forPath(appenderPath, "DUP_ACK:cloud2".getBytes());
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }).forPath(appendersDir);

        assertThrows(SkyLogAdmin.SimulatedControllerFailure.class,
            () -> first.dupStream(CLOUD1, CLOUD2, TOPIC, 0, false, 0, true));

        // The failure hit after the ACKs: progress persisted, nothing installed yet.
        Map<String, Object> marker = readYaml(reconfigPath());
        assertEquals("PROPS_WRITTEN", marker.get("progress"));
        assertEquals("cloud2", marker.get("dstCloud"));
        for (String child : zk.getChildren().forPath(ZooKeeperPaths.getStreamConfigurationsPath(TOPIC))) {
            assertTrue(Long.parseLong(child) < 0, "no DUP configuration before resume");
        }

        newAdmin();

        assertDupInstalled();
        assertMarkerGone();
    }

    @Test
    void restartedAdminKnowsInstalledClouds() throws Exception {
        SkyLogAdmin first = newAdmin();
        prepareAckedStream(first);
        seedMarker("PROPS_WRITTEN", -1);
        newAdmin();
        assertDupInstalled();

        // A third controller rebuilds its per-stream state from the installed configurations.
        SkyLogAdmin third = newAdmin();
        assertEquals(java.util.Set.of(CLOUD1, CLOUD2), third.currentCloudsOf(TOPIC));
    }
}
