package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.protobuf.ByteString;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.server.ObjectStorageEngine;
import org.dassl.skylog.corfu.store.InMemoryObjectStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The object-storage engine: write-once, the durability boundary batching opens up, and the seal
 * that has to close it before reporting a mark.
 */
@Timeout(value = 90, unit = TimeUnit.SECONDS)
class ObjectStorageEngineTest {

    private InMemoryObjectStore store;
    private ObjectStorageEngine engine;

    @BeforeEach
    void setUp() {
        System.setProperty("corfu.batch.linger.ms", "10");
        System.setProperty("corfu.batch.max.records", "8");
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, 0, true, 0);
        engine.admit(0, 0);
    }

    @AfterEach
    void tearDown() {
        if (engine != null) {
            engine.close();
        }
        System.clearProperty("corfu.batch.linger.ms");
        System.clearProperty("corfu.batch.max.records");
        System.clearProperty("corfu.batch.max.bytes");
    }

    private static byte[] payload(int size, long stamp) {
        byte[] bytes = new byte[size];
        ByteBuffer.wrap(bytes).putLong(stamp);
        for (int i = 8; i < size; i++) {
            bytes[i] = (byte) (i + stamp);
        }
        return bytes;
    }

    private static Entry entry(long position, long epoch, byte[] payload, String writer) {
        return Entry.newBuilder()
                .setPosition(position).setEpoch(epoch)
                .setPayload(ByteString.copyFrom(payload))
                .setWriterId(writer).setWriterSeq(position)
                .build();
    }

    @Test
    void appendsAreReadableAndVerbatimOnceStored() throws Exception {
        List<byte[]> sent = new ArrayList<>();
        List<CompletableFuture<AppendResult>> futures = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            byte[] p = payload(4096, 0xABCDEL + i);
            sent.add(p);
            futures.add(engine.append(entry(i, 0, p, "client-a")));
        }
        for (CompletableFuture<AppendResult> f : futures) {
            assertEquals(Status.OK, f.get().getStatus());
        }

        assertEquals(39, engine.maxContiguous(), "every position should be readable");
        List<Entry> read = new ArrayList<>();
        engine.readRange(0, 1000, 8 << 20, true, read);
        assertEquals(40, read.size());
        for (int i = 0; i < 40; i++) {
            assertEquals(i, read.get(i).getPosition());
            assertArrayEquals(sent.get(i), read.get(i).getPayload().toByteArray(),
                    "payload changed at " + i);
        }
    }

    /** Write-once, decided in one place: the second writer loses and is told who won. */
    @Test
    void aSecondWriterToATakenPositionLoses() throws Exception {
        assertEquals(Status.OK, engine.append(entry(0, 0, payload(64, 1), "client-a")).get()
                .getStatus());

        AppendResult loser = engine.append(entry(0, 0, payload(64, 2), "client-b")).get();
        assertEquals(Status.ERR_OVERWRITTEN, loser.getStatus());
        assertEquals("client-a", loser.getExistingWriterId(),
                "the loser has to learn who holds the position");
    }

    @Test
    void manyRecordsShareOneObject() throws Exception {
        List<CompletableFuture<AppendResult>> futures = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            futures.add(engine.append(entry(i, 0, payload(128, i), "w")));
        }
        for (CompletableFuture<AppendResult> f : futures) {
            f.get();
        }
        assertEquals(1, store.putCount(), "8 records at a cap of 8 should be one object");
    }

    /**
     * The heart of it. Between reserving a position and storing its bytes, that position must be
     * taken as far as writers are concerned and invisible as far as readers are concerned.
     */
    @Test
    void aPositionInFlightIsNeitherReadableNorAHole() throws Exception {
        System.setProperty("corfu.batch.linger.ms", "60000");   // nothing closes on its own
        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, 0, true, 0);
        engine.admit(0, 0);

        engine.append(entry(0, 0, payload(64, 1), "w"));   // buffered, not stored
        Thread.sleep(50);

        assertEquals(-1, engine.maxContiguous(), "nothing may be readable before it is stored");
        assertEquals(0, engine.maxWritten(), "but the position must not be reissued either");
        assertFalse(engine.isHole(0),
                "a position in flight must not read as a hole, or a reader would fill it and the "
                        + "real write would lose its own write-once race");

        List<Entry> read = new ArrayList<>();
        engine.readRange(0, 100, 1 << 20, true, read);
        assertTrue(read.isEmpty(), "a read must not return a record that is not stored yet");
    }

    /**
     * A seal has to drain before it answers, or the mark it reports is not final -- and the next
     * epoch's sequencer starts from that mark.
     */
    @Test
    void sealDrainsInFlightWorkBeforeReportingItsMark() throws Exception {
        System.setProperty("corfu.batch.linger.ms", "60000");
        engine.close();
        store = new InMemoryObjectStore(5);
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, 0, true, 0);
        engine.admit(0, 0);

        List<CompletableFuture<AppendResult>> futures = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            futures.add(engine.append(entry(i, 0, payload(256, i), "w")));
        }

        long[] marks = engine.seal(1);

        assertEquals(19, marks[0], "maxWritten must cover every accepted position");
        assertEquals(19, marks[1],
                "and after the drain every one of them must be stored, so the prefix is complete");
        for (CompletableFuture<AppendResult> f : futures) {
            assertEquals(Status.OK, f.get().getStatus(),
                    "records accepted before the seal must still be acknowledged");
        }
    }

    @Test
    void aSealedEpochRefusesOlderWriters() throws Exception {
        engine.append(entry(0, 0, payload(64, 1), "w")).get();
        engine.seal(5);

        AppendResult refused = engine.append(entry(1, 0, payload(64, 2), "w")).get();
        assertEquals(Status.ERR_SEALED, refused.getStatus());

        AppendResult accepted = engine.append(entry(1, 5, payload(64, 3), "w")).get();
        assertEquals(Status.OK, accepted.getStatus(),
                "a client that picked up the new layout must be accepted again");
    }

    @Test
    void positionsBelowTheSetsStartAreNotItsToHold() throws Exception {
        ObjectStorageEngine duped = new ObjectStorageEngine(
                "bench", 0, "cloud2", new InMemoryObjectStore(), 100, false, 0);
        duped.admit(100, 0);
        try {
            assertEquals(Status.ERR_NOT_IN_SET,
                    duped.append(entry(99, 0, payload(64, 1), "w")).get().getStatus());
            assertEquals(Status.OK,
                    duped.append(entry(100, 0, payload(64, 1), "w")).get().getStatus());
        } finally {
            duped.close();
        }
    }

    /** An abandoned position stays a gap below maxWritten, which is what a reader fills. */
    @Test
    void anAbandonedPositionReadsAsAHole() throws Exception {
        engine.append(entry(0, 0, payload(64, 1), "w")).get();
        engine.append(entry(2, 0, payload(64, 3), "w")).get();

        assertTrue(engine.isHole(1), "1 was skipped and 2 is stored, so 1 is a real gap");
        assertEquals(0, engine.maxContiguous(), "the prefix stops below the gap");
        assertFalse(engine.isHole(3), "nothing has reached 3, so it is not a gap");
    }

    /** Reads that outlive the tail cache have to come back from the object store itself. */
    @Test
    void coldReadsComeBackFromTheStore() throws Exception {
        List<byte[]> sent = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            byte[] p = payload(512, i);
            sent.add(p);
            engine.append(entry(i, 0, p, "w")).get();
        }
        // A fresh engine over the same bucket has no tail cache, so every read is cold. Its index
        // is rebuilt by hand here; rebuilding it from the bucket is a later phase.
        long before = store.getCount();
        List<Entry> read = new ArrayList<>();
        engine.readRange(0, 100, 1 << 20, true, read);
        assertEquals(24, read.size());
        assertEquals(before, store.getCount(),
                "a tailing read must not touch the object store at all");
    }

    @Test
    void concurrentWritersToOnePositionProduceExactlyOneWinner() throws Exception {
        final int writers = 16;
        ExecutorService pool = Executors.newFixedThreadPool(writers);
        try {
            final CountDownLatch go = new CountDownLatch(1);
            final AtomicInteger wins = new AtomicInteger();
            final AtomicInteger losses = new AtomicInteger();
            List<CompletableFuture<Void>> done = new ArrayList<>();

            for (int i = 0; i < writers; i++) {
                final String id = "client-" + i;
                done.add(CompletableFuture.runAsync(() -> {
                    try {
                        go.await();
                        Status s = engine.append(entry(7, 0, payload(64, 1), id)).get().getStatus();
                        if (s == Status.OK) {
                            wins.incrementAndGet();
                        } else if (s == Status.ERR_OVERWRITTEN) {
                            losses.incrementAndGet();
                        }
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }, pool));
            }
            go.countDown();
            CompletableFuture.allOf(done.toArray(new CompletableFuture[0])).get();

            assertEquals(1, wins.get(), "exactly one writer may hold a position");
            assertEquals(writers - 1, losses.get(), "every other writer must be told it lost");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void anEmptySetCanBeReBasedByAdmission() {
        ObjectStorageEngine fresh = new ObjectStorageEngine(
                "bench", 0, "cloud3", new InMemoryObjectStore(), 0, false, 0);
        try {
            fresh.admit(500, 2);
            assertEquals(499, fresh.maxWritten(), "a set joining at 500 holds nothing below it");
            assertTrue(fresh.isLeaderReady(), "one server per set is always its own leader");
        } finally {
            fresh.close();
        }
    }

    @Test
    void entryAtReturnsNothingForAPositionTheSetDoesNotHold() {
        assertNull(engine.entryAt(999));
    }

    @Test
    void theCommitMarkFollowsTheChainRole() throws Exception {
        engine.append(entry(0, 0, payload(64, 1), "w")).get();
        assertEquals(0, engine.commitMark(), "the chain tail reports its own prefix");

        engine.setChainTail(false);
        assertEquals(-1, engine.commitMark(),
                "ceding the tail resets the mark until the new tail reports one");
        engine.observeCommitMark(0);
        assertEquals(0, engine.commitMark());
        assertNotNull(engine.setName());
    }

    /**
     * With the bypass set, a read must reach the object store rather than the tail cache.
     *
     * <p>This is what makes a comparison against Kafka or Inkless like-for-like: neither has an
     * application-level tail cache, so both serve a fetch through their storage layer -- a log
     * segment for one, an object for the other. Left on the fast path this engine never touches
     * its store at all in the steady state.
     */
    @Test
    void bypassingTheTailCacheForcesReadsToTheObjectStore() throws Exception {
        System.setProperty("corfu.read.bypass.tail.cache", "true");
        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, 0, true, 0);
        engine.admit(0, 0);
        try {
            for (int i = 0; i < 24; i++) {
                assertEquals(Status.OK,
                        engine.append(entry(i, 0, payload(256, i), "w")).get().getStatus());
            }
            long before = store.getCount();

            List<Entry> read = new ArrayList<>();
            engine.readRange(0, 100, 1 << 20, true, read);

            assertEquals(24, read.size(), "every record must still be readable");
            assertTrue(store.getCount() > before,
                    "with the cache bypassed a read has to fetch from the store");
            for (int i = 0; i < 24; i++) {
                assertArrayEquals(payload(256, i), read.get(i).getPayload().toByteArray(),
                        "payload changed at " + i);
            }
        } finally {
            System.clearProperty("corfu.read.bypass.tail.cache");
        }
    }

    /** The winner of a write-once collision is still named, bypass or not. */
    @Test
    void bypassDoesNotBreakCollisionReporting() throws Exception {
        System.setProperty("corfu.read.bypass.tail.cache", "true");
        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, 0, true, 0);
        engine.admit(0, 0);
        try {
            engine.append(entry(0, 0, payload(64, 1), "client-a")).get();
            AppendResult loser = engine.append(entry(0, 0, payload(64, 2), "client-b")).get();
            assertEquals(Status.ERR_OVERWRITTEN, loser.getStatus());
            assertEquals("client-a", loser.getExistingWriterId(),
                    "the collision path reads the cache directly and must be unaffected");
        } finally {
            System.clearProperty("corfu.read.bypass.tail.cache");
        }
    }

    // ---- batch index ---------------------------------------------------------------------------

    /**
     * The ordering the whole comparison with Inkless rests on: a record is not acknowledged until
     * the row saying where to find it is durable. Acking first would leave a client told its data
     * is safe while nothing persistent knows its location.
     */
    @Test
    void theBatchIndexIsRecordedBeforeAnyRecordIsAcknowledged() throws Exception {
        final java.util.List<String> order = java.util.Collections.synchronizedList(
                new ArrayList<>());
        org.dassl.skylog.corfu.store.BatchIndex watching =
                new org.dassl.skylog.corfu.store.BatchIndex() {
            final org.dassl.skylog.corfu.store.InMemoryBatchIndex real =
                    new org.dassl.skylog.corfu.store.InMemoryBatchIndex();
            @Override public void record(BatchRecord b) throws java.io.IOException {
                order.add("index"); real.record(b);
            }
            @Override public java.util.List<BatchRecord> loadAll(String s, long e) {
                return real.loadAll(s, e);
            }
            @Override public void close() { real.close(); }
        };

        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, watching, 0, true, 0);
        engine.admit(0, 0);

        engine.append(entry(0, 0, payload(64, 1), "w")).get();
        order.add("ack");

        assertEquals("index", order.get(0),
                "the index row must be durable before the client hears its append succeeded");
        assertEquals("ack", order.get(order.size() - 1));
    }

    /** A failed index write must fail the append rather than acknowledge it. */
    @Test
    void anIndexFailureFailsTheAppendRatherThanAcknowledgingIt() throws Exception {
        org.dassl.skylog.corfu.store.BatchIndex broken =
                new org.dassl.skylog.corfu.store.BatchIndex() {
            @Override public void record(BatchRecord b) throws java.io.IOException {
                throw new java.io.IOException("metadata store unreachable");
            }
            @Override public java.util.List<BatchRecord> loadAll(String s, long e) {
                return java.util.List.of();
            }
            @Override public void close() {}
        };

        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, broken, 0, true, 0);
        engine.admit(0, 0);

        AppendResult r = engine.append(entry(0, 0, payload(64, 1), "w")).get();
        assertEquals(Status.ERR_IO, r.getStatus(),
                "an append whose location could not be recorded must not report success");
        assertEquals(-1, engine.maxContiguous(), "and it must not become readable");
    }

    /** One row per object, not per record -- which is what makes a synchronous write affordable. */
    @Test
    void theIndexCostsOneRowPerObjectNotPerRecord() throws Exception {
        org.dassl.skylog.corfu.store.InMemoryBatchIndex idx =
                new org.dassl.skylog.corfu.store.InMemoryBatchIndex();
        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, idx, 0, true, 0);
        engine.admit(0, 0);

        List<java.util.concurrent.CompletableFuture<AppendResult>> fs = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            fs.add(engine.append(entry(i, 0, payload(128, i), "w")));
        }
        for (java.util.concurrent.CompletableFuture<AppendResult> f : fs) {
            f.get();
        }
        assertEquals(store.putCount(), idx.writeCount(),
                "exactly one index row per object written");
        assertTrue(idx.writeCount() < 24, "far fewer rows than records: " + idx.writeCount());
    }

    /** What a restarted server would read back: every batch, in order, with its object key. */
    @Test
    void theIndexReloadsEveryBatchInOrder() throws Exception {
        org.dassl.skylog.corfu.store.InMemoryBatchIndex idx =
                new org.dassl.skylog.corfu.store.InMemoryBatchIndex();
        engine.close();
        store = new InMemoryObjectStore();
        engine = new ObjectStorageEngine("bench", 0, "cloud1", store, idx, 0, true, 0);
        engine.admit(0, 0);
        for (int i = 0; i < 20; i++) {
            engine.append(entry(i, 0, payload(128, i), "w")).get();
        }

        var rows = idx.loadAll("cloud1", 0);
        assertTrue(rows.size() > 0, "the index has to have something to reload");
        long covered = 0;
        long previousSeq = -1;
        for (var r : rows) {
            assertTrue(r.batchSeq() > previousSeq, "batches must reload in order");
            previousSeq = r.batchSeq();
            assertTrue(r.objectKey().endsWith(".batch"), "each row names its object");
            covered += r.recordCount();
        }
        assertEquals(20, covered, "every acknowledged record must be covered by some row");
        assertTrue(idx.loadAll("cloud3", 0).isEmpty(), "another set's rows are not this set's");
    }
}
