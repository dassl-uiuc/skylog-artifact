package org.dassl.skylog.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.function.Function;

public interface LogAdmin {
    Logger LOGGER = LoggerFactory.getLogger(LogAdmin.class);

    Map<String, Function<Properties, LogAdmin>> ADMIN_REGISTRY = new HashMap<>();

    static void register(String type, Function<Properties, LogAdmin> creator) {
        ADMIN_REGISTRY.put(type.toLowerCase(), creator);
    }

    static LogAdmin createAdmin(String type, Properties properties) {
        Function<Properties, LogAdmin> creator = ADMIN_REGISTRY.get(type.toLowerCase());
        if (creator == null) {
            throw new IllegalArgumentException("Unknown log admin type: " + type);
        }
        return creator.apply(properties);
    }

    Boolean createStream(String streamId, int shards, short replications);

    Boolean createStream(String streamId, int shards, short replications, boolean diskless);

    void close();

    Set<String> getStreams();
}
