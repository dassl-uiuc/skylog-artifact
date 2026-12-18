package org.dassl.skylog.client;

import java.util.concurrent.CompletableFuture;

/**
 * The write side of a log client, as the benchmarks actually use it.
 *
 * <p>Extracted so {@link SkyLogAppender} and the Corfu baseline can be swapped behind
 * {@link ClientFactory} without touching the benchmark harness. Every signature here
 * already matched {@code SkyLogAppender}, so implementing this interface changed no
 * existing behaviour.
 *
 * <p><b>Failures are values, not exceptions.</b> {@code SkyLogProducer} wraps
 * {@code send(..).get()} in a {@code catch (RuntimeException)}, so a checked
 * {@code ExecutionException} from an exceptionally-completed future escapes to the
 * thread's outer handler and silently kills that producer thread for the rest of the
 * run -- offered load quietly drops while the CSVs still look plausible. Implementations
 * must therefore never complete the returned future exceptionally, and must instead
 * encode failure as a negative offset:
 *
 * <ul>
 *   <li>{@code -2} the stream is sealed</li>
 *   <li>{@code -1} the append failed after the implementation's internal retries</li>
 * </ul>
 *
 * The producer's {@code if (offset < 0) continue;} has no sleep of its own, so
 * implementations must also back off internally rather than let the caller hot-spin.
 */
public interface ClientAppender {

    /**
     * Appends {@code bytes} and completes with its offset, or with a negative sentinel
     * as described above. Never completes exceptionally.
     *
     * <p>The payload is stored verbatim: the benchmark packs a send timestamp into the
     * first 8 bytes and parses it back out on the read side, so nothing may be wrapped
     * around it.
     */
    CompletableFuture<Long> send(byte[] bytes) throws RuntimeException;

    /** Appends and blocks until the write is durable everywhere it needs to be. */
    long sendAllSync(byte[] bytes) throws RuntimeException;

    /** Highest offset known to be durable across all clouds. */
    long getWatermarkOffset();

    void close();

    /**
     * @param normalClose {@code false} simulates a client crash rather than a clean
     *                    shutdown -- the benchmark drives this from SIGUSR1.
     */
    void close(boolean normalClose);
}
