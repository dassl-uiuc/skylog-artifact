package org.dassl.skylog.client;

import org.dassl.skylog.utils.Function3;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

public interface LogReader<T> {
    Logger LOGGER = LoggerFactory.getLogger(LogReader.class);

    Map<String, Function3<String, Integer, Properties, LogReader<?>>> READER_REGISTRY = new HashMap<>();

    static void register(String type, Function3<String, Integer, Properties, LogReader<?>> creator) {
        READER_REGISTRY.put(type.toLowerCase(), creator);
    }

    static <T> LogReader<T> createReader(String type, String streamId, int shardId, Properties properties) {
        Function3<String, Integer, Properties, LogReader<?>> creator = READER_REGISTRY.get(type.toLowerCase());
        if (creator == null) {
            throw new IllegalArgumentException("Unknown log reader type: " + type);
        }
        return (LogReader<T>) creator.apply(streamId, shardId, properties);
    }

    Iterable<T> read(int limit, int offset) throws RuntimeException;
    List<T>  readAtOffset(long offset);

    void seek(long offset);

    long getTail();

    default void setStreamShard(String streamId, int shardId) {
    }

    default void close() {}
}
