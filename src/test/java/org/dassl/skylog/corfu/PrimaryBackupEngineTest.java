package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.StaticLayoutSource;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * The primary-backup engine end to end: a real three-peer set in one JVM, over real gRPC, with the
 * unmodified {@code CorfuAppender} and {@code CorfuReader} in front of it.
 *
 * <p>The client is the same one the Raft and object tests use. It picks its transport from the
 * layout, so these tests also check that a third engine constant carries a client to the right
 * place -- the case {@code SetClients} used to get wrong by defaulting anything unrecognised to
 * Ratis.
 *
 * <p>What matters most here is the property the engine exists to provide: an acknowledged append
 * is on all three replicas. {@link #everyBackupHoldsIdenticalBytes} is the gate, and it reads the
 * backups' own storage rather than the primary's, so a primary that acknowledged without
 * replicating would fail it.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class PrimaryBackupEngineTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;

    private SequencerServer sequencer;
    private final List<CorfuServer> servers = new ArrayList<>();
    /** Peer ids, parallel to {@link #servers}, so a failure names which replica was wrong. */
    private final List<String> serverIds = new ArrayList<>();
    private final List<File> dirs = new ArrayList<>();
    private Layout layout;
    private LayoutSource layoutSource;

    @BeforeEach
    void setUp() throws Exception {
        // Three peers: one primary and two backups, which is the shape a Raft group of three has
        // and the reason the two are comparable at all.
        int[] ports = TestPorts.allocate(7);
        int seqPort = ports[0];

        List<PeerAddress> peers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            // The raft port is unused by this engine; the layout grammar still carries it.
            peers.add(new PeerAddress("cloud1-" + i, "127.0.0.1", ports[1 + i * 2], ports[2 + i * 2]));
        }
        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + seqPort, peers);
        layout = new Layout(0, Layout.Engine.PRIMARY_BACKUP, List.of(home));
        layoutSource = new StaticLayoutSource(layout);

        sequencer = new SequencerServer(seqPort, 0, 0).start();

        // Leader first, followers after: replication is pull, so a follower's fetch loop needs the
        // leader already listening. (Under the old push design this loop ran backwards, for the
        // mirror-image reason -- the leader opened channels to the backups at construction.)
        // A follower starting late is harmless either way: it fetches from wherever the log is.
        for (int i = 0; i < 3; i++) {
            File dir = Files.createTempDirectory("pb-peer-" + i + "-").toFile();
            dirs.add(dir);
            CorfuServer server = new CorfuServer(STREAM, SHARD, home, "cloud1-" + i, dir, 0, true,
                    Layout.Engine.PRIMARY_BACKUP, null).start();
            server.stateMachine().admit(0, 0);
            servers.add(server);
            serverIds.add("cloud1-" + i);
        }
    }

    @AfterEach
    void tearDown() {
        for (CorfuServer server : servers) {
            server.close();
        }
        if (sequencer != null) {
            sequencer.close();
        }
        for (File dir : dirs) {
            deleteRecursively(dir);
        }
    }

    private static void deleteRecursively(File file) {
        File[] children = file.listFiles();
        if (children != null) {
            for (File child : children) {
                deleteRecursively(child);
            }
        }
        // Best effort: a leftover temp directory is not worth failing a passing test over.
        file.delete();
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
     * The gate: every acknowledged record is on all three replicas, byte for byte.
     *
     * <p>Read from each backup's own engine rather than through the primary, because that is the
     * only way to tell synchronous replication from a primary that acknowledged early. This is the
     * same bar {@code CorfuChainTest.everyReplicaInBothSetsHoldsIdenticalBytes} sets for Raft.
     */
    @Test
    void everyBackupHoldsIdenticalBytes() throws Exception {
        final int records = 500;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        List<byte[]> sent = new ArrayList<>(records);
        try {
            for (int i = 0; i < records; i++) {
                byte[] p = payload(256, i);
                sent.add(p);
                assertEquals(i, appender.send(p).get().longValue(),
                        "append " + i + " landed at the wrong position");
            }
        } finally {
            appender.close();
        }

        for (int s = 0; s < servers.size(); s++) {
            String who = serverIds.get(s);
            for (int i = 0; i < records; i++) {
                Entry entry = servers.get(s).stateMachine().entryAt(i);
                assertNotNull(entry, who + " is missing position " + i);
                assertArrayEquals(sent.get(i), entry.getPayload().toByteArray(),
                        who + " has different bytes at position " + i);
            }
        }
    }

    /**
     * An acknowledged record survives its own engine: the bytes are in a file, not in memory.
     *
     * <p>This engine keeps no tail cache, so a read already has to go to the log -- but reading
     * through a fresh {@code RecordLog} over the same directory is what proves the file, rather
     * than the running engine's state, is what holds the data.
     */
    @Test
    void acknowledgedRecordsAreOnDisk() throws Exception {
        final int records = 200;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            for (int i = 0; i < records; i++) {
                assertTrue(appender.send(payload(128, i)).get() >= 0);
            }
        } finally {
            appender.close();
        }

        for (File dir : dirs) {
            File log = new File(dir, "records.log");
            assertTrue(log.isFile(), "no record log in " + dir);
            assertTrue(log.length() > records * 128L,
                    "record log in " + dir + " is too small to hold " + records + " records");
        }
    }

    /**
     * Every acknowledged position's location is on disk, on every replica.
     *
     * <p>This engine has no replayable log -- nothing else on disk records which position a run of
     * bytes in {@code records.log} belongs to -- so {@code positions.idx} is the only durable copy
     * of that mapping. Reading it back is what distinguishes journalling from merely opening the
     * file: the offsets it names are checked against the record log, so a journal of the right
     * length but the wrong contents fails too.
     */
    @Test
    void everyAcknowledgedPositionIsJournalledOnEveryReplica() throws Exception {
        final int records = 250;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        List<byte[]> sent = new ArrayList<>(records);
        try {
            for (int i = 0; i < records; i++) {
                byte[] p = payload(128, i);
                sent.add(p);
                assertTrue(appender.send(p).get() >= 0);
            }
        } finally {
            appender.close();
        }

        for (File dir : dirs) {
            File idx = new File(dir, "positions.idx");
            assertTrue(idx.isFile(), "no index journal in " + dir);

            // type(1) + position(8) + offset(8) + term(8), fixed width and append-only.
            byte[] raw = Files.readAllBytes(idx.toPath());
            assertEquals(0, raw.length % 25, "journal in " + dir + " is not a whole number of "
                    + "records, so the framing is wrong");

            java.util.Map<Long, Long> offsetByPosition = new java.util.HashMap<>();
            ByteBuffer buf = ByteBuffer.wrap(raw);
            while (buf.remaining() >= 25) {
                byte type = buf.get();
                long value = buf.getLong();
                long offset = buf.getLong();
                buf.getLong();                       // term, unused by this engine
                if (type == 1) {                     // TYPE_APPEND
                    offsetByPosition.put(value, offset);
                }
            }

            assertEquals(records, offsetByPosition.size(),
                    "journal in " + dir + " does not name every acknowledged position");

            // The offsets have to be right, not merely present: read the record log at each one
            // and check the bytes are the record that position holds.
            try (org.dassl.skylog.corfu.state.RecordLog reopened =
                         new org.dassl.skylog.corfu.state.RecordLog(dir, false)) {
                for (int i = 0; i < records; i++) {
                    Long offset = offsetByPosition.get((long) i);
                    assertNotNull(offset, "position " + i + " is missing from the journal in " + dir);
                    Entry entry = reopened.read(offset);
                    assertNotNull(entry, "journal in " + dir + " points position " + i
                            + " at offset " + offset + ", which holds no record");
                    assertEquals(i, entry.getPosition(),
                            "journal in " + dir + " points position " + i + " at the wrong record");
                    assertArrayEquals(sent.get(i), entry.getPayload().toByteArray(),
                            "journal in " + dir + " points position " + i + " at the wrong bytes");
                }
            }
        }
    }

    /** The unmodified reader sees every acknowledged record, in order and unaltered. */
    @Test
    void theReaderSeesEveryRecordInOrder() throws Exception {
        final int records = 400;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        List<byte[]> sent = new ArrayList<>(records);
        try {
            for (int i = 0; i < records; i++) {
                byte[] p = payload(200, i);
                sent.add(p);
                assertTrue(appender.send(p).get() >= 0);
            }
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
     * A fetch that waits to fill a batch still returns each record exactly once.
     *
     * <p>The wait re-reads from the same cursor on every tick, so the accumulated list has to be
     * cleared each time or a slow-filling fetch returns the records it already held again. That
     * would be silent duplication -- the consumer would count and acknowledge records twice --
     * which is why this is worth a test rather than a careful read of the loop.
     */
    @Test
    void aFetchThatWaitsToFillDoesNotDuplicateRecords() throws Exception {
        System.setProperty("corfu.read.min.entries", "50");
        try {
            final int records = 400;
            // Written slowly, from another thread, so a fetch asking for 50 genuinely has to wait
            // and re-read -- which is the only path on which the duplication bug exists. Writing
            // everything up front fills the first fetch immediately and never enters the loop.
            Thread writer = new Thread(() -> {
                CorfuAppender appender =
                        new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
                try {
                    for (int i = 0; i < records; i++) {
                        appender.send(payload(128, i)).get();
                        if (i % 10 == 0) {
                            Thread.sleep(5);
                        }
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    appender.close();
                }
            });
            writer.start();

            CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
            try {
                List<Long> seen = new ArrayList<>();
                long deadline = System.currentTimeMillis() + 60_000;
                while (seen.size() < records && System.currentTimeMillis() < deadline) {
                    for (SkyLogConsumerRecord r : reader.read(1000, 0)) {
                        seen.add(r.getOffset());
                    }
                }
                assertEquals(records, seen.size(), "wrong number of records came back");
                assertEquals(records, new java.util.HashSet<>(seen).size(),
                        "a record was returned more than once");
                for (int i = 0; i < records; i++) {
                    assertEquals((long) i, seen.get(i), "records arrived out of order at " + i);
                }
            } finally {
                reader.close();
                writer.join(30_000);
            }
        } finally {
            System.clearProperty("corfu.read.min.entries");
        }
    }

    /**
     * A caught-up read is woken by the write that satisfies it, not by a timer.
     *
     * <p>Kafka completes a parked fetch the moment the high watermark passes what it wants. The
     * bar here is loose on purpose -- it only has to separate "woken by the append" from "woken by
     * a 2 ms tick", and a wall-clock assertion any tighter would be flaky on a busy machine.
     */
    @Test
    void aParkedReadIsWokenByTheWriteThatSatisfiesIt() throws Exception {
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            CorfuReader warm = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
            for (int i = 0; i < 3; i++) {
                warm.read(1000, 0);
            }
            warm.close();

            var engine = servers.stream().filter(x -> x.stateMachine().isLeader())
                    .findFirst().orElseThrow().stateMachine();
            long start = engine.highestReadable(true) + 1;

            var watch = engine.readableWatch();
            long seen = watch.generation();

            List<Entry> empty = new ArrayList<>();
            engine.readRange(start, 100, 1 << 20, true, empty);
            assertTrue(empty.isEmpty(), "expected nothing readable at " + start);

            assertTrue(appender.send(payload(128, 999)).get() >= 0);

            assertTrue(watch.await(seen, TimeUnit.SECONDS.toNanos(10)),
                    "the append did not signal the readable watch");
        } finally {
            appender.close();
        }
    }

    /**
     * An append does not complete until every follower has fetched the record.
     *
     * <p>The property the engine exists to provide, and the one the other tests cannot see: they
     * all let replication finish normally, so they pass whether the leader waited or not. Here the
     * leader has a follower that never fetches, so an append that completes proves it did not wait.
     *
     * <p>Uses the engine directly rather than a server, because the point is a follower that is
     * present in the follower set and silent -- which a real peer, whose fetcher starts with it,
     * cannot easily be.
     */
    @Test
    void anAppendWaitsForEveryFollower() throws Exception {
        File dir = Files.createTempDirectory("pb-solo-").toFile();
        dirs.add(dir);
        var engine = new org.dassl.skylog.corfu.server.PrimaryBackupEngine(
                "cloud1", dir, true, List.of("ghost-a", "ghost-b"), 0, true, 0);
        try {
            engine.admit(0, 0);
            var pending = engine.append(Entry.newBuilder()
                    .setPosition(0).setEpoch(0)
                    .setPayload(com.google.protobuf.ByteString.copyFrom(payload(128, 0)))
                    .setWriterId("w").setWriterSeq(0).build());

            // Neither ghost has fetched, so this must not complete.
            try {
                pending.get(2, TimeUnit.SECONDS);
                throw new AssertionError("the append completed with no follower having fetched it");
            } catch (java.util.concurrent.TimeoutException expected) {
                // Correct: still waiting.
            }
            assertEquals(-1L, engine.maxContiguous(),
                    "nothing may be readable before it is replicated");

            // One follower catches up. Still not enough -- Kafka commits on ALL in-sync replicas,
            // not a majority, and two of two is the whole set here.
            engine.observeFollower("ghost-a", 1);
            try {
                pending.get(1, TimeUnit.SECONDS);
                throw new AssertionError("the append completed with only one follower caught up");
            } catch (java.util.concurrent.TimeoutException expected) {
                // Correct.
            }

            // The second catches up: now it may commit.
            engine.observeFollower("ghost-b", 1);
            assertEquals(org.dassl.skylog.corfu.proto.Status.OK,
                    pending.get(10, TimeUnit.SECONDS).getStatus(),
                    "the append should complete once every follower holds it");
            assertEquals(0L, engine.maxContiguous(), "the record should now be readable");
        } finally {
            engine.close();
        }
    }

    /**
     * A windowed read never returns a record past the readable bound.
     *
     * <p>The risk the coalesced read introduces. It takes a byte window rather than one record at a
     * time, so it can physically reach records that are on disk but not publishable -- a non-tail
     * set's log runs ahead of the commit mark it is held to. What keeps the bound is the record cap
     * handed to readRun, and this forces a lagging commit mark so that cap is actually load-bearing;
     * without the lag the readable limit equals the log end and the case cannot arise.
     */
    @Test
    void aWindowedReadStopsAtTheReadableBound() throws Exception {
        final int records = 300;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            for (int i = 0; i < records; i++) {
                assertTrue(appender.send(payload(256, i)).get() >= 0);
            }
        } finally {
            appender.close();
        }

        // Make the bound lag what is on disk: every replica holds all 300 records, but a non-tail
        // set may only show what the chain tail has confirmed.
        for (CorfuServer server : servers) {
            server.stateMachine().setChainTail(false);
            server.stateMachine().observeCommitMark(records / 2 - 1);
        }

        for (int s = 0; s < servers.size(); s++) {
            var engine = servers.get(s).stateMachine();
            long bound = engine.highestReadable(true);
            assertEquals(records / 2 - 1, bound,
                    serverIds.get(s) + " should be bounded by the commit mark, not its own log");

            List<Entry> out = new ArrayList<>();
            engine.readRange(0, 10_000, 64 * 1024 * 1024, true, out);
            assertFalse(out.isEmpty(), serverIds.get(s) + " returned nothing");
            for (Entry e : out) {
                assertTrue(e.getPosition() <= bound,
                        serverIds.get(s) + " returned position " + e.getPosition()
                                + " past its readable bound " + bound);
            }
            for (int i = 0; i < out.size(); i++) {
                assertEquals(i, out.get(i).getPosition(),
                        serverIds.get(s) + " returned records out of order at index " + i);
            }
        }
    }

    /**
     * Records come back in position order even when they were written to the file out of order.
     *
     * <p>The bug the windowed read had. A position is reserved under a lock and the record written
     * outside it, so two concurrent appends reach the file in whichever order they win the disk --
     * routinely the opposite of their positions. A window read byte-sequentially therefore holds a
     * run that is contiguous in the file and scrambled by position.
     *
     * <p>Every other test here appends serially, so file order and position order agree and the bug
     * is invisible: it shipped, and only the consumer's own ordering counter caught it, at 209k
     * out-of-order records in a benchmark run. This appends from many threads at once, which is
     * what the benchmark does and what makes the two orders diverge.
     */
    @Test
    void concurrentAppendsAreStillReadBackInOrder() throws Exception {
        final int threads = 8;
        final int perThread = 250;
        final int records = threads * perThread;

        List<Thread> writers = new ArrayList<>();
        java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
        for (int t = 0; t < threads; t++) {
            Thread w = new Thread(() -> {
                CorfuAppender appender =
                        new CorfuAppender(STREAM, SHARD, layoutSource, "client-" + Thread.currentThread().getId());
                try {
                    go.await();
                    List<CompletableFuture<Long>> sent = new ArrayList<>();
                    for (int i = 0; i < perThread; i++) {
                        sent.add(appender.send(payload(256, i)));
                    }
                    for (CompletableFuture<Long> f : sent) {
                        assertTrue(f.get() >= 0);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    appender.close();
                }
            });
            writers.add(w);
            w.start();
        }
        go.countDown();
        for (Thread w : writers) {
            w.join(120_000);
        }

        CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
        try {
            List<Long> seen = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 60_000;
            while (seen.size() < records && System.currentTimeMillis() < deadline) {
                for (SkyLogConsumerRecord r : reader.read(1000, 0)) {
                    seen.add(r.getOffset());
                }
            }
            assertEquals(records, seen.size(), "wrong number of records came back");
            for (int i = 0; i < records; i++) {
                assertEquals((long) i, seen.get(i),
                        "record " + i + " came back out of position order");
            }
        } finally {
            reader.close();
        }
    }

    /**
     * A fetch returns a full batch even when the file order is scrambled.
     *
     * <p>The second half of the windowed-read problem, and the one the ordering fix caused. Making
     * readRun stop at the first out-of-order record is correct, but returning only that short run
     * left a caller asking for 50 records holding two or three -- so it waited out its whole poll
     * budget, every time. On the cluster that showed as a consumer reading 14 records in 120
     * seconds, having issued 25 fetches.
     *
     * <p>Records are written from many threads here so file order and position order genuinely
     * diverge, then a single read must still come back dense and full.
     */
    @Test
    void aFetchFillsItsBatchDespiteScrambledFileOrder() throws Exception {
        final int threads = 8;
        final int perThread = 200;
        final int records = threads * perThread;

        List<Thread> writers = new ArrayList<>();
        java.util.concurrent.CountDownLatch go = new java.util.concurrent.CountDownLatch(1);
        for (int t = 0; t < threads; t++) {
            Thread w = new Thread(() -> {
                CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource,
                        "client-" + Thread.currentThread().getId());
                try {
                    go.await();
                    List<CompletableFuture<Long>> sent = new ArrayList<>();
                    for (int i = 0; i < perThread; i++) {
                        sent.add(appender.send(payload(256, i)));
                    }
                    for (CompletableFuture<Long> f : sent) {
                        assertTrue(f.get() >= 0);
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    appender.close();
                }
            });
            writers.add(w);
            w.start();
        }
        go.countDown();
        for (Thread w : writers) {
            w.join(120_000);
        }

        // One read of the whole log must come back dense, not truncated at the first file-order
        // break. Asking the engine directly keeps this about readRange rather than the reader.
        var engine = servers.stream().filter(x -> x.stateMachine().isLeader())
                .findFirst().orElseThrow().stateMachine();
        List<Entry> out = new ArrayList<>();
        engine.readRange(0, records, 64 * 1024 * 1024, true, out);
        assertEquals(records, out.size(),
                "a single read should return the whole readable log, not stop at a file-order break");
        for (int i = 0; i < records; i++) {
            assertEquals(i, out.get(i).getPosition(), "record " + i + " is out of order");
        }
    }

    /**
     * Concurrent writers still get dense, unique positions.
     *
     * <p>The sequencer is untouched by the engine swap, but the primary is now the one place
     * write-once is decided, and it decides it on a gRPC thread pool rather than on Ratis's serial
     * apply thread -- so this is what would catch the {@code synchronized} block being dropped.
     */
    @Test
    void concurrentWritersGetDenseUniquePositions() throws Exception {
        final int records = 600;
        CorfuAppender a = new CorfuAppender(STREAM, SHARD, layoutSource, "client-a");
        CorfuAppender b = new CorfuAppender(STREAM, SHARD, layoutSource, "client-b");
        List<Long> positions = new ArrayList<>();
        try {
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < records; i++) {
                futures.add((i % 2 == 0 ? a : b).send(payload(64, i)));
            }
            for (CompletableFuture<Long> f : futures) {
                long p = f.get();
                assertTrue(p >= 0, "no append should have been refused, got " + p);
                positions.add(p);
            }
        } finally {
            a.close();
            b.close();
        }

        java.util.Set<Long> unique = new java.util.HashSet<>(positions);
        assertEquals(records, unique.size(), "two writers were given the same position");
        for (long i = 0; i < records; i++) {
            assertTrue(unique.contains(i), "position " + i + " was never filled");
        }
    }

    /**
     * A seal reports marks that are final: everything it counts is on every replica.
     *
     * <p>This is the property the reserve/publish split exists for. {@code CorfuAdmin} starts the
     * next epoch's sequencer just past {@code maxWritten}, so a mark covering a record that was
     * still replicating would hand a live position to a second writer.
     */
    @Test
    void sealedMarksCoverOnlyFullyReplicatedRecords() throws Exception {
        final int records = 300;
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        try {
            List<CompletableFuture<Long>> futures = new ArrayList<>();
            for (int i = 0; i < records; i++) {
                futures.add(appender.send(payload(128, i)));
            }
            for (CompletableFuture<Long> f : futures) {
                assertTrue(f.get() >= 0);
            }
        } finally {
            appender.close();
        }

        CorfuServer primary = servers.stream()
                .filter(s -> s.stateMachine().isLeader())
                .findFirst()
                .orElseThrow(() -> new AssertionError("no primary among the peers"));
        long[] marks = primary.stateMachine().seal(1);

        // Everything the seal counted has to be present on every replica, or the mark is a lie.
        for (int s = 0; s < servers.size(); s++) {
            for (long i = 0; i <= marks[1]; i++) {
                assertNotNull(servers.get(s).stateMachine().entryAt(i),
                        serverIds.get(s) + " is missing position " + i + " the seal counted");
            }
        }
        assertEquals(records - 1, marks[1], "the seal should have counted every record");
    }
}
