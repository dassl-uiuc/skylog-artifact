package org.dassl.skylog.client;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Background thread that continuously polls watermark stream and maintains
 * a cached watermark offset value. Multiple SkyLogAppender instances can
 * share a single WatermarkReader to minimize I/O overhead.
 */
public class WatermarkReader implements Runnable {
    private static final Logger LOGGER = LoggerFactory.getLogger(WatermarkReader.class);

    private final String streamId;
    private final int shardId;
    private final LogReader<ConsumerRecord<String, byte[]>> watermarkLogReader;
    private final AtomicLong latestWatermark;
    private final AtomicBoolean running;

    /**
     * Creates a new WatermarkReader for the specified stream.
     *
     * @param streamId The base stream ID (watermark stream name will be derived)
     * @param shardId The shard ID
     * @param properties Properties for creating the LogReader
     */
    public WatermarkReader(String streamId, int shardId, Properties properties) {
        this.streamId = streamId;
        this.shardId = shardId;
        this.latestWatermark = new AtomicLong(0L);
        this.running = new AtomicBoolean(true);

        String watermarkStreamId = SkyLogReader.getWatermarkStreamId(streamId);
        String logType = properties.getProperty("log_type");

        this.watermarkLogReader = LogReader.createReader(logType, watermarkStreamId, shardId, properties);
        LOGGER.info("Created WatermarkReader for stream {} (watermark stream: {})", streamId, watermarkStreamId);
    }

    @Override
    public void run() {
        LOGGER.info("WatermarkReader thread started for stream {}", streamId);

        while (running.get()) {
            try {
                // Poll watermark stream for new records
                Iterable<ConsumerRecord<String, byte[]>> records = watermarkLogReader.read(100, 0);

                for (ConsumerRecord<String, byte[]> record : records) {
                    try {
                        byte[] payload = record.value();

                        if (payload != null && payload.length >= Long.BYTES) {
                            // Extract the watermark offset from the payload
                            ByteBuffer buffer = ByteBuffer.wrap(payload);
                            long watermarkOffset = buffer.getLong();

                            // Update cached watermark if this is newer
                            long currentWatermark = latestWatermark.get();
                            if (watermarkOffset > currentWatermark) {
                                latestWatermark.set(watermarkOffset);
                            }
                        }
                    } catch (Exception e) {
                        LOGGER.error("Failed to deserialize watermark record for stream {}", streamId, e);
                    }
                }

            } catch (Exception e) {
                LOGGER.error("Error polling watermark stream for {}", streamId, e);
                Thread.currentThread().interrupt();
                break;
            }
        }

        LOGGER.info("WatermarkReader thread stopped for stream {}", streamId);
        if (watermarkLogReader != null) {
            try {
                watermarkLogReader.close();
            } catch (Exception e) {
                LOGGER.warn("Error closing watermark LogReader for stream {}", streamId, e);
            }
        }
    }

    /**
     * Gets the latest cached watermark offset.
     * This is a non-blocking read of the cached value.
     *
     * @return The latest watermark offset
     */
    public long getLatestWatermark() {
        return latestWatermark.get();
    }

    /**
     * Stops the background polling thread and closes the LogReader.
     */
    public void shutdown() {
        running.set(false);
    }

    /**
     * Checks if the reader is still running.
     */
    public boolean isRunning() {
        return running.get();
    }
}
