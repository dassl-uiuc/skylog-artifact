package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.dassl.skylog.corfu.proto.Entry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Collects records into batches and writes each batch as one object.
 *
 * <p>This is the Inkless move, and the reason it is worth making: a 4 KB record written as its own
 * object would pay a full round trip to the store per record, and be charged per request for the
 * privilege. Batching amortizes both.
 *
 * <p>A batch closes on whichever comes first -- an age, a byte count, or a record count. The age
 * is the interesting one, and it is mostly a <b>cost</b> knob rather than a latency knob: the
 * request rate is one PUT per linger interval per set regardless of load, while the latency it
 * adds is small beside the PUT itself. Batches are also smaller than they look, because the
 * records in flight at any moment are spread across the whole append latency rather than arriving
 * together.
 *
 * <p>Records are acknowledged only once the object holding them is durable, which is the whole
 * point: {@link #add} hands back a future that completes after the PUT returns, never before.
 */
public final class BatchAccumulator implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(BatchAccumulator.class);

    /** What a completed batch tells the engine, so it can publish the positions it now holds. */
    public interface BatchListener {
        /**
         * Called once per batch, after its object is durable and before the records in it are
         * acknowledged.
         *
         * @param batchSeq the batch's number within this set, the high half of a locator
         * @param key the object it was written to, so a cold read knows what to fetch
         * @param entries the records it holds, in the order their record indices refer to
         */
        void onStored(long batchSeq, String key, List<Entry> entries) throws IOException;

        /** Called instead when the object could not be written. */
        void onFailed(long batchSeq, List<Entry> entries, Throwable cause);
    }

    private final ObjectStore store;
    private final String keyPrefix;
    private final long lingerMillis;
    private final int maxBytes;
    private final int maxRecords;
    private final BatchListener listener;

    /** Bounds how many objects are being written at once, so a slow store applies backpressure. */
    private final Semaphore inFlight;
    private final int maxInFlight;
    private final ExecutorService uploads;
    private final ScheduledFlusher flusher;

    private final Object lock = new Object();
    private List<Entry> open = new ArrayList<>();
    private List<CompletableFuture<Void>> waiters = new ArrayList<>();
    private int openBytes;
    private long openSince;
    private long openEpoch;
    private long nextBatchSeq;
    private boolean closed;

    private final AtomicLong batchesWritten = new AtomicLong();
    private final AtomicLong recordsWritten = new AtomicLong();

    public BatchAccumulator(ObjectStore store, String keyPrefix, long lingerMillis, int maxBytes,
                            int maxRecords, int maxInFlight, BatchListener listener) {
        this.store = store;
        this.keyPrefix = keyPrefix;
        this.lingerMillis = lingerMillis;
        this.maxBytes = maxBytes;
        this.maxRecords = Math.min(maxRecords, Locator.MAX_RECORD + 1);
        this.listener = listener;
        this.maxInFlight = Math.max(1, maxInFlight);
        this.inFlight = new Semaphore(this.maxInFlight);
        ThreadFactory threads = r -> {
            Thread t = new Thread(r, "corfu-batch-upload");
            t.setDaemon(true);
            return t;
        };
        this.uploads = Executors.newCachedThreadPool(threads);
        this.flusher = new ScheduledFlusher();
        this.flusher.start();
    }

    /**
     * Adds a record to the open batch.
     *
     * <p>The returned future completes when the object holding it is durable -- not when it is
     * buffered. The caller has already claimed the position; this is what makes it publishable.
     */
    public CompletableFuture<Void> add(Entry entry, long epoch) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        List<Entry> ready = null;
        List<CompletableFuture<Void>> readyWaiters = null;
        long readySeq = 0;
        long readyEpoch = 0;

        synchronized (lock) {
            if (closed) {
                done.completeExceptionally(new IllegalStateException("accumulator is closed"));
                return done;
            }
            if (open.isEmpty()) {
                openSince = System.nanoTime();
                openEpoch = epoch;
            }
            open.add(entry);
            waiters.add(done);
            openBytes += entry.getPayload().size();

            if (open.size() >= maxRecords || openBytes >= maxBytes) {
                readySeq = nextBatchSeq++;
                readyEpoch = openEpoch;
                ready = open;
                readyWaiters = waiters;
                open = new ArrayList<>();
                waiters = new ArrayList<>();
                openBytes = 0;
            }
        }

        if (ready != null) {
            submit(readySeq, readyEpoch, ready, readyWaiters);
        }
        return done;
    }

    /**
     * Closes the open batch and waits for every in-flight upload to settle.
     *
     * <p>A seal calls this after raising its barrier: no new record can be accepted, so once this
     * returns every record the set accepted is either stored or failed, and the high-water mark it
     * reports is final. Under Raft the replicated log gives that ordering instead.
     */
    public void flushAndAwait(long timeoutMillis) throws InterruptedException {
        flushNow();
        // Acquiring every permit is only possible once no upload holds one, which is exactly the
        // condition being waited for.
        if (!inFlight.tryAcquire(maxInFlight, timeoutMillis, TimeUnit.MILLISECONDS)) {
            LOGGER.warn("timed out after {} ms waiting for uploads to settle", timeoutMillis);
            return;
        }
        inFlight.release(maxInFlight);
    }

    /** Closes the open batch, if any, without waiting for it. */
    public void flushNow() {
        List<Entry> ready;
        List<CompletableFuture<Void>> readyWaiters;
        long seq;
        long epoch;
        synchronized (lock) {
            if (open.isEmpty()) {
                return;
            }
            seq = nextBatchSeq++;
            epoch = openEpoch;
            ready = open;
            readyWaiters = waiters;
            open = new ArrayList<>();
            waiters = new ArrayList<>();
            openBytes = 0;
        }
        submit(seq, epoch, ready, readyWaiters);
    }

    private void submit(long batchSeq, long epoch, List<Entry> entries,
                        List<CompletableFuture<Void>> batchWaiters) {
        try {
            inFlight.acquire();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failAll(batchSeq, entries, batchWaiters, e);
            return;
        }
        uploads.execute(() -> {
            try {
                final String key = keyFor(epoch, batchSeq);
                byte[] object = BatchCodec.encode(entries, epoch);
                store.put(key, object);
                batchesWritten.incrementAndGet();
                recordsWritten.addAndGet(entries.size());
                // The index is updated before anyone is told their record landed, so a reader can
                // never be pointed at a position the engine has not published.
                // Anything this listener does -- publishing the index, recording the batch's
                // location durably -- happens before a single waiter is completed, so a record is
                // never acknowledged before everything needed to find it again is in place. If it
                // throws, the batch fails rather than being acked on a half-written index.
                listener.onStored(batchSeq, key, entries);
                for (CompletableFuture<Void> w : batchWaiters) {
                    w.complete(null);
                }
            } catch (Throwable t) {
                failAll(batchSeq, entries, batchWaiters, t);
            } finally {
                inFlight.release();
            }
        });
    }

    private void failAll(long batchSeq, List<Entry> entries,
                         List<CompletableFuture<Void>> batchWaiters, Throwable cause) {
        LOGGER.warn("batch {} of {} records failed", batchSeq, entries.size(), cause);
        try {
            listener.onFailed(batchSeq, entries, cause);
        } catch (Throwable t) {
            LOGGER.warn("batch failure listener threw", t);
        }
        for (CompletableFuture<Void> w : batchWaiters) {
            w.completeExceptionally(cause);
        }
    }

    /**
     * Keys carry the epoch and are zero-padded, so a prefix listing comes back in batch order and
     * a reconfiguration's objects are visibly separated from the previous epoch's.
     */
    private String keyFor(long epoch, long batchSeq) {
        return String.format("%s/%010d/%016d.batch", keyPrefix, epoch, batchSeq);
    }

    public long batchesWritten() {
        return batchesWritten.get();
    }

    public long recordsWritten() {
        return recordsWritten.get();
    }

    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
        }
        flushNow();
        try {
            flushAndAwait(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        flusher.interrupt();
        uploads.shutdown();
    }

    /** Closes a batch that has been open longer than the linger interval. */
    private final class ScheduledFlusher extends Thread {

        ScheduledFlusher() {
            super("corfu-batch-linger");
            setDaemon(true);
        }

        @Override
        public void run() {
            final long tick = Math.max(1, lingerMillis / 2);
            while (true) {
                try {
                    Thread.sleep(tick);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                boolean due;
                synchronized (lock) {
                    due = !open.isEmpty()
                            && System.nanoTime() - openSince >= lingerMillis * 1_000_000L;
                }
                if (due) {
                    flushNow();
                }
            }
        }
    }
}
