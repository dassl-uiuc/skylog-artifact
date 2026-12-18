package org.dassl.skylog.client;


import org.dassl.skylog.utils.Function3;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;

public interface LogAppender {
    Logger LOGGER = LoggerFactory.getLogger(LogAppender.class);

    Map<String, Function3<String, Integer, Properties, LogAppender>> APPENDER_REGISTRY = new HashMap<>();

    static void register(String type, Function3<String, Integer, Properties, LogAppender> creator) {
        APPENDER_REGISTRY.put(type.toLowerCase(), creator);
    }

    static LogAppender createAppender(String type, String streamId, int shardId, Properties properties) {
        Function3<String, Integer, Properties, LogAppender> creator = APPENDER_REGISTRY.get(type.toLowerCase());
        if (creator == null) {
            throw new IllegalArgumentException("Unknown log appender type: " + type);
        }
        return creator.apply(streamId, shardId, properties);
    }

    CompletableFuture<Long> send(byte[] bytes) throws RuntimeException;
    
    default void close() {}
}
