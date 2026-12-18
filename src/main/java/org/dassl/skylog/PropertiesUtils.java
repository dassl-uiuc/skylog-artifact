package org.dassl.skylog;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class PropertiesUtils {
    private static final Logger LOGGER = LoggerFactory.getLogger(PropertiesUtils.class);

    /** System property naming a directory whose files override the bundled classpath resources. */
    public static final String CONF_DIR_PROPERTY = "skylog.conf.dir";
    /** Environment variable equivalent of {@link #CONF_DIR_PROPERTY} (the system property wins). */
    public static final String CONF_DIR_ENV = "SKYLOG_CONF_DIR";

    private static final Set<String> LOGGED = ConcurrentHashMap.newKeySet();

    public static Properties fromMap(Map<String, Object> map) {
        Properties props = new Properties();
        for (Map.Entry<String, Object> entry : map.entrySet()) {
            props.setProperty(entry.getKey(), String.valueOf(entry.getValue()));
        }
        return props;
    }

    /** The configured override directory, or null when neither the property nor the env var is set. */
    public static Path confDir() {
        String dir = System.getProperty(CONF_DIR_PROPERTY);
        if (dir == null || dir.isBlank()) {
            dir = System.getenv(CONF_DIR_ENV);
        }
        if (dir == null || dir.isBlank()) {
            return null;
        }
        return Paths.get(dir);
    }

    /**
     * Opens a configuration file by name. If a config dir is configured (system property
     * skylog.conf.dir, else env SKYLOG_CONF_DIR) and {@code <dir>/<name>} exists, that file is
     * used; otherwise a resource on the classpath (the jar bundles no cluster configuration;
     * tests put theirs in src/test/resources). Returns null when neither exists.
     * The chosen source is logged once per name.
     */
    public static InputStream openConfig(String name) {
        Path dir = confDir();
        if (dir != null) {
            Path file = dir.resolve(name);
            if (Files.isRegularFile(file)) {
                try {
                    InputStream in = Files.newInputStream(file);
                    logSource(name, file.toAbsolutePath().toString());
                    return in;
                } catch (IOException e) {
                    throw new RuntimeException("Failed to open configuration file " + file, e);
                }
            }
        }
        InputStream in = PropertiesUtils.class.getClassLoader().getResourceAsStream(name);
        if (in != null) {
            logSource(name, dir == null ? "classpath" : "classpath (not found in " + dir + ")");
        }
        return in;
    }

    private static void logSource(String name, String source) {
        if (LOGGED.add(name)) {
            LOGGER.info("Loaded configuration {} from {}", name, source);
        }
    }

    public static Map<String, Properties> fromResource(String resourceName) {
        InputStream input = openConfig(resourceName);
        if (input == null) {
            Path dir = confDir();
            throw new RuntimeException("Configuration file " + resourceName + " not found "
                    + (dir == null ? "(no config directory set: set " + CONF_DIR_ENV + " or -D" + CONF_DIR_PROPERTY + ")"
                                   : "in " + dir + " or on the classpath")
                    + ". Cluster configuration is generated from artifact/config/cluster.env by"
                    + " artifact/config/gen_conf.sh.");
        }
        Yaml yaml = new Yaml();
        Map<String, Object> cloudsConfig;
        try (InputStream in = input) {
            cloudsConfig = yaml.load(in);
        } catch (IOException e) {
            throw new RuntimeException("Failed to read " + resourceName, e);
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> clouds = (List<Map<String, Object>>) cloudsConfig.get("clouds");
        Map<String, Properties> props = new HashMap<>();

        for (Map<String, Object> cloud : clouds) {
            String cloudName = (String) cloud.get("name");
            String propPath = (String) cloud.get("prop_path");

            Properties prop = new Properties();
            try (InputStream propInput = openConfig(propPath)) {
                if (propInput == null) {
                    throw new RuntimeException("Properties file cannot be found: " + propPath);
                }
                prop.load(propInput);
            } catch (IOException e) {
                throw new RuntimeException("Failed to load properties from " + propPath, e);
            }

            for (Map.Entry<String, Object> entry : cloud.entrySet()) {
                if (entry.getValue() != null) {
                    prop.setProperty(entry.getKey(), String.valueOf(entry.getValue()));
                    System.out.print(entry.getKey() + "=" + String.valueOf(entry.getValue()) + ";\n");
                }
            }

            props.put(cloudName, prop);
        }

        // add other non-cloud properties, like ZK address. todo: this way is not elegant
        Properties otherProp = new Properties();
        cloudsConfig.forEach((k, v) -> {
            if (v instanceof String) {
                otherProp.setProperty(k, (String) v);
            }
        });
        props.put("other", otherProp);

        return props;
    }

    public static Map<String, Properties> fromResource() {
        return fromResource("clouds.yml");
    }
}
