package org.dassl.skylog.corfu.client;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

import org.dassl.skylog.corfu.proto.Entry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds entries briefly on the client so several travel in one request.
 *
 * <p>Off by default, and it exists for one purpose: to reproduce the batching topology of a
 * diskless Kafka, where a record waits in the producer's own accumulator ({@code linger.ms}) and
 * then again in the broker's before its object is uploaded. Two windows in series, each paid in
 * full.
 *
 * <p>This design has one window, not two. A Corfu client asks the sequencer for a position per
 * record and sends it, because the position is what orders the log and there is nothing to
 * accumulate before it is known. So the comparison is not like-for-like on batching depth, and
 * turning this on is how that difference is measured rather than argued about. Numbers taken with
 * it enabled describe Corfu configured to match a comparator, not Corfu.
 *
 * <p>What it does <b>not</b> change is the sequencer: a token is still acquired per record, before
 * the entry reaches this class. Batching tokens as well would amortize away a round trip the
 * measurement is meant to include.
 */
final class ClientBatcher {

    private static final Logger LOGGER = LoggerFactory.getLogger(ClientBatcher.class);

    /** One record waiting for company, and the future its caller is blocked on. */
    private record Pending(Entry entry, CompletableFuture<Long> done) {}

    private final long lingerMillis;
    private final int maxRecords;
    private final int maxBytes;

    /** Given a batch, writes it down the chain and answers with one position per entry. */
    private final Function<List<Entry>, CompletableFuture<List<Long>>> writer;

    private final Object lock = new Object();
    private List<Pending> open = new ArrayList<>();
    private int openBytes;
    private long openSince;
    private volatile boolean closed;
    private final Thread flusher;

    ClientBatcher(long lingerMillis, int maxRecords, int maxBytes,
                  Function<List<Entry>, CompletableFuture<List<Long>>> writer) {
        this.lingerMillis = Math.max(1, lingerMillis);
        this.maxRecords = Math.max(1, maxRecords);
        this.maxBytes = Math.max(1, maxBytes);
        this.writer = writer;
        this.flusher = new Thread(this::lingerLoop, "corfu-client-linger");
        this.flusher.setDaemon(true);
        this.flusher.start();
    }

    /**
     * Adds an entry, returning the future its caller waits on.
     *
     * <p>The entry already carries its position: the sequencer was consulted before this point, so
     * a batch is a set of records that each already know where they belong.
     */
    CompletableFuture<Long> add(Entry entry) {
        CompletableFuture<Long> done = new CompletableFuture<>();
        List<Pending> ready = null;
        synchronized (lock) {
            if (closed) {
                done.complete(-1L);
                return done;
            }
            if (open.isEmpty()) {
                openSince = System.nanoTime();
            }
            open.add(new Pending(entry, done));
            openBytes += entry.getPayload().size();
            if (open.size() >= maxRecords || openBytes >= maxBytes) {
                ready = takeOpen();
            }
        }
        if (ready != null) {
            submit(ready);
        }
        return done;
    }

    /** Closes the open batch, if any. Caller must hold {@code lock}. */
    private List<Pending> takeOpen() {
        List<Pending> ready = open;
        open = new ArrayList<>();
        openBytes = 0;
        return ready;
    }

    private void submit(List<Pending> batch) {
        List<Entry> entries = new ArrayList<>(batch.size());
        for (Pending p : batch) {
            entries.add(p.entry());
        }
        writer.apply(entries).whenComplete((positions, error) -> {
            if (error != null) {
                // Never exceptionally: SkyLogProducer catches only RuntimeException around get(),
                // so a checked failure here would kill a producer thread for the rest of the run.
                LOGGER.debug("client batch of {} failed", batch.size(), error);
                for (Pending p : batch) {
                    p.done().complete(-1L);
                }
                return;
            }
            for (int i = 0; i < batch.size(); i++) {
                // One outcome per record: a position refused mid-batch must not fail the rest.
                batch.get(i).done().complete(
                        i < positions.size() ? positions.get(i) : -1L);
            }
        });
    }

    private void lingerLoop() {
        final long tick = Math.max(1, lingerMillis / 2);
        while (!closed) {
            try {
                Thread.sleep(tick);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            List<Pending> ready = null;
            synchronized (lock) {
                if (!open.isEmpty()
                        && System.nanoTime() - openSince >= lingerMillis * 1_000_000L) {
                    ready = takeOpen();
                }
            }
            if (ready != null) {
                submit(ready);
            }
        }
    }

    void close() {
        List<Pending> ready;
        synchronized (lock) {
            closed = true;
            ready = open.isEmpty() ? null : takeOpen();
        }
        if (ready != null) {
            submit(ready);
        }
        flusher.interrupt();
    }
}
