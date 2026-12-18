package org.dassl.skylog.broker;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.dassl.skylog.PropertiesUtils;
import org.dassl.skylog.client.SkyLogReader;
import org.dassl.skylog.utils.ZooKeeperPaths;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.yaml.snakeyaml.Yaml;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

public class AdminTest {
    final String TOPIC1 = "test1";
    final String TOPIC2 = "test2";
    final String CLOUD1 = "cloud1";
    final String CLOUD2 = "cloud2";
    EmbeddedKafkaBroker embeddedKafka1;
    EmbeddedKafkaBroker embeddedKafka2;
    TestingServer zkServer;
    SkyLogAdmin admin;
    CuratorFramework zkClient;

    @BeforeEach
    void setUp() {
        embeddedKafka1 = new EmbeddedKafkaKraftBroker(1, 1, TOPIC1);
        embeddedKafka1.afterPropertiesSet();
        embeddedKafka2 = new EmbeddedKafkaKraftBroker(1, 1);
        embeddedKafka2.afterPropertiesSet();

        assertDoesNotThrow(() -> {
            zkServer = new TestingServer(true);
            zkServer.start();
        });

        zkClient = CuratorFrameworkFactory.newClient(zkServer.getConnectString(), new RetryOneTime(100));
        zkClient.start();

        Properties prop1 = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafka1));
        prop1.setProperty("log_type", "kafka");
        Properties prop2 = PropertiesUtils.fromMap(KafkaTestUtils.producerProps(embeddedKafka2));
        prop2.setProperty("log_type", "kafka");
        Map<String, Properties> props = new HashMap<>();
        props.put(CLOUD1, prop1);
        props.put(CLOUD2, prop2);

        Properties otherProp = new Properties();
        otherProp.setProperty("zookeeper.connect", zkServer.getConnectString());
        props.put("other", otherProp);

        admin = new SkyLogAdmin(props);
    }

    @AfterEach
    void tearDown() {
        admin.close();

        embeddedKafka1.destroy();
        embeddedKafka2.destroy();

        zkClient.close();
        assertDoesNotThrow(() -> zkServer.close());
    }

    @Test
    public void testListStreams() {
        assertDoesNotThrow(() -> assertTrue(admin.listStreams(CLOUD1).contains(TOPIC1)));
    }

    @Test
    public void testCreateStream() {
        assertDoesNotThrow(() -> assertTrue(admin.createStream(CLOUD1, TOPIC2, 1, (short)1, true, false)));
        assertDoesNotThrow(() -> assertTrue(admin.listStreams(CLOUD1).contains(TOPIC1)));
        assertDoesNotThrow(() -> assertTrue(admin.listStreams(CLOUD1).contains(TOPIC2)));
    }

    @Test
    public void testDupStream() {
        assertDoesNotThrow(() -> assertTrue(admin.createStream(CLOUD1, TOPIC2, 1, (short)1, true, false)));

        String appenderDir = ZooKeeperPaths.getStreamAppendersPath(TOPIC2);
        String appenderPath = ZooKeeperPaths.getAppenderPath(TOPIC2, "0");
        
        // Create appender node to simulate client registration
        assertDoesNotThrow(() -> zkClient.create().forPath(appenderPath, new byte[0]));

        assertDoesNotThrow(() -> {
                zkClient.getData().usingWatcher((Watcher) event -> {
                    if (event.getType() == Watcher.Event.EventType.NodeDataChanged) {
                        assertDoesNotThrow(() -> {
                            // Read the data from /streams/{streamId}/appenders
                            byte[] data = zkClient.getData().forPath(appenderDir);
                            assertTrue(data != null && data.length > 0);
                            String yamlData = new String(data);
                            Yaml yaml = new Yaml();
                            Map<String, Object> parsedData = yaml.load(yamlData);

                            String operation = (String) parsedData.get("operation");
                            assertEquals("DUP", operation);
                            String cloudName = (String) parsedData.get("cloudName");
                            assertEquals(CLOUD2, cloudName);

                            // Write response to individual appender node (just write response, no new connections)
                            String response = "DUP_ACK:" + cloudName;
                            zkClient.setData().forPath(appenderPath, response.getBytes());
                        });
                    }
                }).forPath(appenderDir);
            }
        );
        
        // Now test the DUP operation
        assertTrue(admin.dupStream(CLOUD1, CLOUD2, TOPIC2, 0, true));
        assertTrue(admin.listStreams(CLOUD2).contains(TOPIC2));
        assertTrue(admin.listStreams(CLOUD2).contains(SkyLogReader.getOrderStreamId(TOPIC2)));
        
        // Verify the configuration path has children and they're not empty
        String configPath = ZooKeeperPaths.getStreamConfigurationsPath(TOPIC2);
        assertDoesNotThrow(() -> {
            List<String> children = zkClient.getChildren().forPath(configPath);
            assertFalse(children.isEmpty(), "Configuration path should have children");

            children.forEach(child -> {
                long parsedOffset = Long.parseLong(child);
                String childPath = configPath + "/" + child;
                
                assertDoesNotThrow(() -> {
                    byte[] data = zkClient.getData().forPath(childPath);
                    assertNotNull(data, "Configuration data should not be null");
                    assertTrue(data.length > 0, "Configuration data should not be empty");
                    
                    String yamlData = new String(data);
                    Yaml yaml = new Yaml();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> cloudConfig = (Map<String, Object>) yaml.load(yamlData);
                    assertNotNull(cloudConfig, "Cloud configuration should not be null");
                    assertFalse(cloudConfig.isEmpty(), "Cloud configuration should not be empty");

                    assertTrue(cloudConfig.containsKey(CLOUD1));
                    if (parsedOffset >= 0) {
                        assertTrue(cloudConfig.containsKey(CLOUD2));
                        @SuppressWarnings("unchecked")
                        Map<String, Object> cloud2Info = (Map<String, Object>) cloudConfig.get(CLOUD2);
                        assertFalse(Boolean.parseBoolean((String) cloud2Info.get("is_main")), "CLOUD2 should not be main");
                    }

                    @SuppressWarnings("unchecked")
                    Map<String, Object> cloud1Info = (Map<String, Object>) cloudConfig.get(CLOUD1);
                    assertTrue(Boolean.parseBoolean((String) cloud1Info.get("is_main")), "CLOUD1 should be main");
                });
            });
        });
    }

    @Test
    public void testMoveStream() {
        assertDoesNotThrow(() -> assertTrue(admin.createStream(CLOUD1, TOPIC2, 1, (short)1, true, false)));

        String appenderDir = ZooKeeperPaths.getStreamAppendersPath(TOPIC2);
        String appenderPath = ZooKeeperPaths.getAppenderPath(TOPIC2, "0");

        assertDoesNotThrow(() -> zkClient.create().forPath(appenderPath, new byte[0]));

        assertDoesNotThrow(() -> {
            zkClient.getData().usingWatcher(new Watcher() {
                private int triggerCount = 0;
                
                @Override
                public void process(WatchedEvent event) {
                    if (event.getType() == Event.EventType.NodeDataChanged) {
                        triggerCount++;
                        assertDoesNotThrow(() -> {
                            // Read the data from /streams/{streamId}/appenders and re-register watch
                            byte[] data = zkClient.getData().usingWatcher(this).forPath(appenderDir);
                            assertTrue(data != null && data.length > 0);
                            String yamlData = new String(data);
                            Yaml yaml = new Yaml();
                            Map<String, Object> parsedData = yaml.load(yamlData);

                            String operation = (String) parsedData.get("operation");
                            String cloudName = (String) parsedData.get("cloudName");
                            String fromCloud = (String) parsedData.get("fromCloud");
                            
                            if (triggerCount == 1) {
                                // First trigger: INIT_MOVE operation with CLOUD2
                                assertEquals("INIT_MOVE", operation);
                                assertEquals(CLOUD2, cloudName);
                                assertEquals(CLOUD1, fromCloud);
                                String response = "INIT_MOVE_ACK:" + cloudName;
                                zkClient.setData().forPath(appenderPath, response.getBytes());
                            } else if (triggerCount == 2) {
                                // Second trigger: MOVE operation with CLOUD1
                                assertEquals("MOVE", operation);
                                assertEquals(CLOUD2, cloudName);
                                assertEquals(CLOUD1, fromCloud);
                                String response = "MOVE_ACK:" + cloudName;
                                zkClient.setData().forPath(appenderPath, response.getBytes());
                            }
                        });
                    }
                }
            }).forPath(appenderDir);
        });
        
        // Now test the MOVE operation
        assertTrue(admin.moveStream(CLOUD1, CLOUD2, TOPIC2, 0));

        String configPath = ZooKeeperPaths.getStreamConfigurationsPath(TOPIC2);
        assertDoesNotThrow(() -> {
            List<String> children = zkClient.getChildren().forPath(configPath);
            assertFalse(children.isEmpty(), "Configuration path should have children");

            children.forEach(child -> {
                long parsedOffset = Long.parseLong(child);
                String childPath = configPath + "/" + child;
                
                assertDoesNotThrow(() -> {
                    byte[] data = zkClient.getData().forPath(childPath);
                    assertNotNull(data, "Configuration data should not be null");
                    assertTrue(data.length > 0, "Configuration data should not be empty");
                    
                    String yamlData = new String(data);
                    Yaml yaml = new Yaml();
                    @SuppressWarnings("unchecked")
                    Map<String, Object> cloudConfig = (Map<String, Object>) yaml.load(yamlData);
                    assertNotNull(cloudConfig, "Cloud configuration should not be null");
                    assertFalse(cloudConfig.isEmpty(), "Cloud configuration should not be empty");

                    assertTrue(cloudConfig.containsKey(CLOUD1));

                    if (parsedOffset >= 0) {
                        assertTrue(cloudConfig.containsKey(CLOUD2));
                        @SuppressWarnings("unchecked")
                        Map<String, Object> cloud2Info = (Map<String, Object>) cloudConfig.get(CLOUD2);
                        assertTrue(Boolean.parseBoolean((String) cloud2Info.get("is_main")), "CLOUD2 should be main");

                        assertTrue(cloudConfig.containsKey("offsetA"));
                        assertTrue(cloudConfig.containsKey("offsetB"));
                        assertTrue(cloudConfig.containsKey("offsetC"));
                        assertTrue(((Number) cloudConfig.get("offsetA")).longValue() < ((Number) cloudConfig.get("offsetB")).longValue());
                    }

                    @SuppressWarnings("unchecked")
                    Map<String, Object> cloud1Info = (Map<String, Object>) cloudConfig.get(CLOUD1);

                    if (parsedOffset >= 0) {
                        assertFalse(Boolean.parseBoolean((String) cloud1Info.get("is_main")), "CLOUD1 should not be main at offset " + parsedOffset);
                    } else {
                        assertTrue(Boolean.parseBoolean((String) cloud1Info.get("is_main")), "CLOUD1 should be main at offset -1");
                    }
                });
            });
        });
    }
}
