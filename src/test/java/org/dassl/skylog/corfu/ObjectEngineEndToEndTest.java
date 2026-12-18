package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.StaticLayoutSource;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.dassl.skylog.corfu.store.InMemoryObjectStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The whole object-storage path in one JVM: the real appender and reader, over real gRPC, against
 * a server whose durability is an object store rather than a Raft log.
 *
 * <p>The client here is the same {@code CorfuAppender} the Raft tests use, unmodified. It picks
 * its transport from the layout, so this also checks that the engine field carries a client to the
 * right place without the benchmark harness knowing anything has changed.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class ObjectEngineEndToEndTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;

    private SequencerServer sequencer;
    private CorfuServer server;
    private InMemoryObjectStore store;
    private Layout layout;
    private LayoutSource layoutSource;

    @BeforeEach
    void setUp() throws Exception {
        System.setProperty("corfu.batch.linger.ms", "5");
        System.setProperty("corfu.batch.max.records", "64");

        int[] ports = TestPorts.allocate(3);
        int seqPort = ports[0];
        int raftPort = ports[1];      // unused by this engine; the layout grammar still carries it
        int grpcPort = ports[2];

        PeerAddress peer = new PeerAddress("cloud1-0", "127.0.0.1", raftPort, grpcPort);
        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + seqPort, List.of(peer));
        layout = new Layout(0, Layout.Engine.OBJECT, List.of(home));
        layoutSource = new StaticLayoutSource(layout);

        sequencer = new SequencerServer(seqPort, 0, 0).start();
        store = new InMemoryObjectStore();
        server = new CorfuServer(STREAM, SHARD, home, "cloud1-0", null, 0, true,
                Layout.Engine.OBJECT, store).start();
        server.stateMachine().admit(0, 0);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
        if (sequencer != null) {
            sequencer.close();
        }
        System.clearProperty("corfu.batch.linger.ms");
        System.clearProperty("corfu.batch.max.records");
    }

    private static byte[] payload(int size, long stamp) {
        byte[] bytes = new byte[size];
        ByteBuffer.wrap(bytes).putLong(stamp);
        for (int i = 8; i < size; i++) {
            bytes[i] = (byte) (i + stamp);
        }
        return bytes;
    }

    /**
     * The gate for this phase: an unmodified client, writing over gRPC, landing dense positions in
     * a bucket and reading them back byte for byte.
     */
    @Test
    void appendsAreDenseAndReadBackVerbatim() throws Exception {
        final int records = 2000;
        final int payloadSize = 256;

        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        List<byte[]> sent = new ArrayList<>(records);
        try {
            for (int i = 0; i < records; i++) {
                byte[] p = payload(payloadSize, i);
                sent.add(p);
                long position = appender.send(p).get();
                assertEquals(i, position, "append " + i + " landed at " + position);
            }
        } finally {
            appender.close();
        }

        // One PUT per record here, and that is correct rather than a batching failure: this loop
        // waits for each append before issuing the next, so there is never more than one record in
        // flight for a batch to collect. Batching pays off with concurrent writers, which is what
        // the benchmark has and what batchingAmortizesPutsAcrossConcurrentWriters covers.
        assertTrue(store.putCount() > 0, "the records have to be in the bucket");

        CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
        try {
            List<SkyLogConsumerRecord> read = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 60_000;
            while (read.size() < records && System.currentTimeMillis() < deadline) {
                for (SkyLogConsumerRecord r : reader.read(1000, 0)) {
                    read.add(r);
                }
            }
            assertEquals(records, read.size(), "every acknowledged record must be readable");
            for (int i = 0; i < records; i++) {
                assertEquals(i, read.get(i).getOffset());
                assertArrayEquals(sent.get(i), read.get(i).getPayloads(),
                        "payload changed at " + i);
            }
        } finally {
            reader.close();
        }
    }

    /**
     * Batching only helps when appends overlap, which is the shape the benchmark produces: 60
     * threads with 4 in flight each. Issued together, many records should share far fewer objects.
     */
    @Test
    void batchingAmortizesPutsAcrossConcurrentWriters() throws Exception {
        final int records = 512;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            List<java.util.concurrent.CompletableFuture<Long>> inFlight = new ArrayList<>();
            for (int i = 0; i < records; i++) {
                inFlight.add(appender.send(payload(256, i)));
            }
            for (java.util.concurrent.CompletableFuture<Long> f : inFlight) {
                assertTrue(f.get() >= 0, "no append should have been refused");
            }
        } finally {
            appender.close();
        }

        assertTrue(store.putCount() < records / 4,
                "512 overlapping records should have cost well under 128 PUTs, took "
                        + store.putCount());
    }

    /**
     * An acknowledged append is durable, not merely accepted. Reading through a fresh engine over
     * the same bucket proves the bytes are in the store rather than only in the tail cache.
     */
    @Test
    void acknowledgedRecordsAreInTheBucketNotJustInMemory() throws Exception {
        final int records = 200;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            for (int i = 0; i < records; i++) {
                assertTrue(appender.send(payload(128, i)).get() >= 0);
            }
        } finally {
            appender.close();
        }

        long stored = 0;
        for (String key : store.list("corfu/" + STREAM + "/" + SHARD + "/cloud1/")) {
            stored += org.dassl.skylog.corfu.store.BatchCodec.recordCount(store.get(key));
        }
        assertEquals(records, stored,
                "every acknowledged record must be present in an object, not just cached");
    }

    /** The sequencer is untouched by the storage swap, so a client still gets dense positions. */
    @Test
    void theSequencerStillOrdersConcurrentWriters() throws Exception {
        CorfuAppender a = new CorfuAppender(STREAM, SHARD, layoutSource, "client-a");
        CorfuAppender b = new CorfuAppender(STREAM, SHARD, layoutSource, "client-b");
        try {
            List<java.util.concurrent.CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < 100; i++) {
                futures.add((i % 2 == 0 ? a : b).send(payload(64, i)));
            }
            java.util.Set<Long> positions = new java.util.HashSet<>();
            for (java.util.concurrent.CompletableFuture<Long> f : futures) {
                long p = f.get();
                assertTrue(p >= 0, "no append should have been refused");
                assertTrue(positions.add(p), "position " + p + " was handed out twice");
            }
            assertEquals(100, positions.size());
        } finally {
            a.close();
            b.close();
        }
    }

    /** A seal shuts out the old epoch, and the client discovers it exactly as it does under Raft. */
    @Test
    void aSealRefusesTheNextAppendFromAStaleClient() throws Exception {
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            for (int i = 0; i < 20; i++) {
                assertTrue(appender.send(payload(64, i)).get() >= 0);
            }
            long[] marks = server.stateMachine().seal(1);
            assertEquals(19, marks[0], "the seal must account for everything acknowledged");
            assertEquals(19, marks[1], "and the drain must leave the prefix complete");

            long refused = appender.send(payload(64, 99)).get();
            assertEquals(-2L, refused, "a stale client must be told the epoch is sealed");
        } finally {
            appender.close();
        }
        assertNotNull(server.stateMachine().setName());
    }

    /**
     * Client-side batching is off by default, and turning it on must not change what a client
     * sees: same positions, same payloads, same density. Only the number of requests changes.
     */
    @Test
    void clientSideBatchingPreservesEveryRecord() throws Exception {
        System.setProperty("corfu.client.batch.linger.ms", "20");
        System.setProperty("corfu.client.batch.max.records", "16");
        try {
            final int records = 200;
            CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-b");
            List<byte[]> sent = new ArrayList<>();
            java.util.Map<Long, byte[]> byPosition = new java.util.HashMap<>();
            List<java.util.concurrent.CompletableFuture<Long>> futures = new ArrayList<>();
            try {
                for (int i = 0; i < records; i++) {
                    byte[] p = payload(256, i);
                    sent.add(p);
                    futures.add(appender.send(p));
                }
                // Keyed by the position each record was actually given: with batching the
                // sequencer is still consulted per record, so a record's position is decided
                // before it enters a batch and need not follow call order.
                for (int i = 0; i < futures.size(); i++) {
                    long pos = futures.get(i).get();
                    assertTrue(pos >= 0, "no append should have been refused, got " + pos);
                    assertNull(byPosition.put(pos, sent.get(i)),
                            "position " + pos + " handed out twice");
                }
                assertEquals(records, byPosition.size());
            } finally {
                appender.close();
            }

            CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
            try {
                List<SkyLogConsumerRecord> read = new ArrayList<>();
                long deadline = System.currentTimeMillis() + 60_000;
                while (read.size() < records && System.currentTimeMillis() < deadline) {
                    for (SkyLogConsumerRecord r : reader.read(1000, 0)) {
                        read.add(r);
                    }
                }
                assertEquals(records, read.size(), "every batched record must be readable");
                for (SkyLogConsumerRecord r : read) {
                    byte[] expected = byPosition.get(r.getOffset());
                    assertNotNull(expected, "read a position nobody was given: " + r.getOffset());
                    assertArrayEquals(expected, r.getPayloads(),
                            "the record at position " + r.getOffset() + " is not the one that "
                                    + "was assigned that position");
                }
            } finally {
                reader.close();
            }
        } finally {
            System.clearProperty("corfu.client.batch.linger.ms");
            System.clearProperty("corfu.client.batch.max.records");
        }
    }

    /** A lone record still lands: the linger timer has to close a batch nothing else joins. */
    @Test
    void aSingleBatchedRecordStillCompletes() throws Exception {
        System.setProperty("corfu.client.batch.linger.ms", "20");
        try {
            CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-c");
            try {
                long pos = appender.send(payload(128, 7)).get(30, TimeUnit.SECONDS);
                assertTrue(pos >= 0, "a batch of one must still be sent, got " + pos);
            } finally {
                appender.close();
            }
        } finally {
            System.clearProperty("corfu.client.batch.linger.ms");
        }
    }
}
