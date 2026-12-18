package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.ByteString;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.store.BatchAccumulator;
import org.dassl.skylog.corfu.store.InMemoryObjectStore;
import org.dassl.skylog.corfu.store.ObjectStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Batching, and the one rule that makes an acknowledgement mean something: a record is not
 * acknowledged until the object holding it has been written.
 */
@Timeout(value = 60, unit = TimeUnit.SECONDS)
class BatchAccumulatorTest {

    private static Entry entry(long position, int payloadSize) {
        byte[] payload = new byte[payloadSize];
        return Entry.newBuilder()
                .setPosition(position).setEpoch(1)
                .setPayload(ByteString.copyFrom(payload))
                .setWriterId("w").setWriterSeq(position)
                .build();
    }


    /**
     * Delegates to a real in-memory store, letting one operation be intercepted. Written against
     * the interface rather than by subclassing the fake, so the fake stays final and a test cannot
     * accidentally depend on its internals.
     */
    private static class DelegatingStore implements ObjectStore {
        final InMemoryObjectStore delegate = new InMemoryObjectStore();

        @Override
        public void put(String key, byte[] body) throws IOException {
            delegate.put(key, body);
        }

        @Override
        public byte[] get(String key) throws IOException {
            return delegate.get(key);
        }

        @Override
        public byte[] getRange(String key, long offset, int length) throws IOException {
            return delegate.getRange(key, offset, length);
        }

        @Override
        public List<String> list(String prefix) throws IOException {
            return delegate.list(prefix);
        }

        @Override
        public void delete(String key) throws IOException {
            delegate.delete(key);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /** Records what the accumulator publishes, in the order it publishes it. */
    private static final class Recorder implements BatchAccumulator.BatchListener {
        final ConcurrentLinkedQueue<Long> storedBatches = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<Long> storedPositions = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<Long> failedPositions = new ConcurrentLinkedQueue<>();

        @Override
        public void onStored(long batchSeq, String key, List<Entry> entries) {
            storedBatches.add(batchSeq);
            entries.forEach(e -> storedPositions.add(e.getPosition()));
        }

        @Override
        public void onFailed(long batchSeq, List<Entry> entries, Throwable cause) {
            entries.forEach(e -> failedPositions.add(e.getPosition()));
        }
    }

    @Test
    void manyRecordsBecomeOneObject() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore();
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "set", 60_000, 1 << 20, 10, 4, recorder)) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                futures.add(acc.add(entry(i, 100), 1));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();

            assertEquals(1, store.putCount(), "ten records should have cost one PUT");
            assertEquals(10, recorder.storedPositions.size());
            assertEquals(1, acc.batchesWritten());
            assertEquals(10, acc.recordsWritten());
        }
    }

    /**
     * The property the whole design rests on. A future must not complete until the object exists,
     * because the client treats completion as durability.
     */
    @Test
    void noRecordIsAcknowledgedBeforeItsObjectIsWritten() throws Exception {
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger putsStarted = new AtomicInteger();
        ObjectStore blocking = new DelegatingStore() {
            @Override
            public void put(String key, byte[] body) throws IOException {
                putsStarted.incrementAndGet();
                try {
                    release.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException(e);
                }
                super.put(key, body);
            }
        };
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                blocking, "set", 60_000, 1 << 20, 2, 4, recorder)) {
            CompletableFuture<Void> first = acc.add(entry(0, 10), 1);
            CompletableFuture<Void> second = acc.add(entry(1, 10), 1);

            // The batch is full and its PUT has begun, but it has not returned.
            while (putsStarted.get() == 0) {
                Thread.sleep(1);
            }
            assertFalse(first.isDone(), "acknowledged before the object was stored");
            assertFalse(second.isDone(), "acknowledged before the object was stored");
            assertTrue(recorder.storedPositions.isEmpty(), "published before the object was stored");

            release.countDown();
            first.get();
            second.get();
            assertEquals(2, recorder.storedPositions.size());
        }
    }

    @Test
    void aBatchClosesOnItsByteLimit() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore();
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "set", 60_000, 4096, 1000, 4, recorder)) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                futures.add(acc.add(entry(i, 1024), 1));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();
            assertEquals(1, store.putCount(), "4 x 1 KB should have hit the 4 KB limit exactly");
        }
    }

    @Test
    void aBatchClosesOnItsAgeWhenNothingElseArrives() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore();
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "set", 20, 1 << 20, 1000, 4, recorder)) {
            // One lone record, far below either size trigger.
            CompletableFuture<Void> only = acc.add(entry(0, 10), 1);
            only.get(30, TimeUnit.SECONDS);
            assertEquals(1, store.putCount(), "the linger timer should have closed the batch");
        }
    }

    /**
     * A seal raises its barrier and then drains. Once the drain returns, everything accepted is
     * stored -- which is what makes the mark it reports final.
     */
    @Test
    void flushAndAwaitLeavesNothingInFlight() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore(5);   // 5ms per PUT
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "set", 60_000, 4096, 4, 8, recorder)) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 30; i++) {
                futures.add(acc.add(entry(i, 512), 1));
            }
            acc.flushAndAwait(30_000);

            for (int i = 0; i < futures.size(); i++) {
                assertTrue(futures.get(i).isDone(),
                        "record " + i + " was still in flight after the drain returned");
            }
            assertEquals(30, recorder.storedPositions.size(),
                    "every accepted record must be published by the time the drain returns");
        }
    }

    @Test
    void aFailedPutFailsEveryRecordInItsBatch() throws Exception {
        ObjectStore broken = new DelegatingStore() {
            @Override
            public void put(String key, byte[] body) throws IOException {
                throw new IOException("bucket is on fire");
            }
        };
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                broken, "set", 60_000, 1 << 20, 3, 4, recorder)) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                futures.add(acc.add(entry(i, 10), 1));
            }
            for (CompletableFuture<Void> f : futures) {
                assertThrows(ExecutionException.class, f::get);
            }
            assertEquals(3, recorder.failedPositions.size(),
                    "the engine has to hear about every position it claimed");
            assertTrue(recorder.storedPositions.isEmpty());
        }
    }

    /** Batch numbers are the high half of a locator, so they must be dense and ordered. */
    @Test
    void batchNumbersAreSequential() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore();
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "set", 60_000, 1 << 20, 1, 1, recorder)) {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                futures.add(acc.add(entry(i, 10), 1));
            }
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get();
            assertEquals(List.of(0L, 1L, 2L, 3L, 4L), new ArrayList<>(recorder.storedBatches));
        }
    }

    /** Keys carry the epoch, so a reconfiguration's objects never collide with the last epoch's. */
    @Test
    void keysAreEpochScopedAndOrdered() throws Exception {
        InMemoryObjectStore store = new InMemoryObjectStore();
        Recorder recorder = new Recorder();
        try (BatchAccumulator acc = new BatchAccumulator(
                store, "bench/0/cloud1", 60_000, 1 << 20, 1, 1, recorder)) {
            acc.add(entry(0, 10), 7).get();
            acc.add(entry(1, 10), 8).get();
        }
        List<String> epoch7 = store.list("bench/0/cloud1/0000000007/");
        List<String> epoch8 = store.list("bench/0/cloud1/0000000008/");
        assertEquals(1, epoch7.size(), "epoch 7's object should sit under its own prefix");
        assertEquals(1, epoch8.size());
        assertTrue(epoch7.get(0).endsWith(".batch"));
    }
}
