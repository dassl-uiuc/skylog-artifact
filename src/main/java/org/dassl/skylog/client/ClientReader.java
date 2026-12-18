package org.dassl.skylog.client;

import org.dassl.skylog.SkyLogConsumerRecord;

/**
 * The read side of a log client, as the benchmarks actually use it.
 *
 * <p>Extracted so {@link SkyLogReader} and the Corfu baseline can be swapped behind
 * {@link ClientFactory}. Every signature here already matched {@code SkyLogReader}.
 */
public interface ClientReader {

    /**
     * Returns the next batch of records, blocking up to the implementation's poll
     * timeout when caught up.
     *
     * <p>Both arguments are advisory, matching the existing {@code KafkaReader}, which
     * ignores them entirely; {@code SkyLogConsumer} always passes {@code (1000, 0)}.
     *
     * <p>A record with a {@code null} payload is meaningful, not a bug: it marks a
     * suppressed duplicate or a hole-filled position. {@code SkyLogConsumer} already
     * counts those separately and skips them, which keeps junk out of the end-to-end
     * latency parse.
     */
    Iterable<SkyLogConsumerRecord> read(int limit, int offset);

    /** Dumps implementation-specific counters at end of run. */
    void printStat();

    void close();
}
