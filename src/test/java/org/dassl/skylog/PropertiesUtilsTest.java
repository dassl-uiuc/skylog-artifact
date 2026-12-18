package org.dassl.skylog;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

public class PropertiesUtilsTest {
    @TempDir
    Path confDir;

    @AfterEach
    void clear() {
        System.clearProperty(PropertiesUtils.CONF_DIR_PROPERTY);
    }

    @Test
    void classpathWhenNoOverride() {
        System.clearProperty(PropertiesUtils.CONF_DIR_PROPERTY);
        // SKYLOG_CONF_DIR may be set in a developer shell; only assert when it is not.
        if (System.getenv(PropertiesUtils.CONF_DIR_ENV) != null) {
            return;
        }
        Map<String, Properties> props = PropertiesUtils.fromResource("conftest_clouds.yml");
        assertEquals("classpath-broker:9092", props.get("cloud1").getProperty("bootstrap.servers"));
        assertEquals("classpath-zk:2181", props.get("other").getProperty("zookeeper.connect"));
    }

    @Test
    void overrideDirWinsPerFile() throws Exception {
        // Only the .properties file is overridden; the yml still comes from the classpath.
        Files.writeString(confDir.resolve("conftest_cloud1.properties"), "bootstrap.servers=override-broker:9092\n");
        System.setProperty(PropertiesUtils.CONF_DIR_PROPERTY, confDir.toString());

        Map<String, Properties> props = PropertiesUtils.fromResource("conftest_clouds.yml");
        assertEquals("override-broker:9092", props.get("cloud1").getProperty("bootstrap.servers"));
        assertEquals("classpath-zk:2181", props.get("other").getProperty("zookeeper.connect"));
    }

    @Test
    void overrideDirYmlAndProperties() throws Exception {
        Files.writeString(confDir.resolve("conftest_clouds.yml"),
            "zookeeper.connect: \"override-zk:2181\"\n"
                + "clouds:\n"
                + "  - name: cloudX\n"
                + "    log_type: kafka\n"
                + "    prop_path: only_in_dir.properties\n");
        Files.writeString(confDir.resolve("only_in_dir.properties"), "bootstrap.servers=dir-broker:9092\n");
        System.setProperty(PropertiesUtils.CONF_DIR_PROPERTY, confDir.toString());

        Map<String, Properties> props = PropertiesUtils.fromResource("conftest_clouds.yml");
        assertTrue(props.containsKey("cloudX"));
        assertFalse(props.containsKey("cloud1"));
        assertEquals("dir-broker:9092", props.get("cloudX").getProperty("bootstrap.servers"));
        assertEquals("override-zk:2181", props.get("other").getProperty("zookeeper.connect"));
    }

    @Test
    void missingEverywhereFails() {
        System.setProperty(PropertiesUtils.CONF_DIR_PROPERTY, confDir.toString());
        assertThrows(RuntimeException.class, () -> PropertiesUtils.fromResource("does_not_exist.yml"));
    }
}
