package org.dassl.skylog.corfu;

import org.apache.curator.test.TestingServer;
import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.admin.CorfuAdmin;
import org.dassl.skylog.corfu.admin.ReconfigReport;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutStore;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.ZkLayoutSource;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The two reconfigurations the experiments actually measure, driven end to end against a live
 * cluster with a client appending throughout.
 */
class CorfuAdminTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;
    private static final int PEERS_PER_SET = 3;
    private static final int BATCH = 60;

    private TestingServer zk;
    private LayoutStore store;
    private CorfuAdmin admin;
    private SequencerServer homeSequencer;
    private SequencerServer mirrorSequencer;
    private SequencerServer thirdSequencer;
    private String thirdSeq;
    private List<PeerAddress> thirdPeers;
    private final List<CorfuServer> servers = new ArrayList<>();

    private ReplicaSet home;
    private ReplicaSet mirrorSpec;
    private Path tempDir;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        this.tempDir = tempDir;
        zk = new TestingServer(true);

        int[] ports = TestPorts.allocate(3 + 3 * PEERS_PER_SET * 2);
        int p = 0;
        String homeSeq = "127.0.0.1:" + ports[p++];
        String mirrorSeq = "127.0.0.1:" + ports[p++];
        thirdSeq = "127.0.0.1:" + ports[p++];

        List<PeerAddress> homePeers = new ArrayList<>();
        List<PeerAddress> mirrorPeers = new ArrayList<>();
        for (int i = 0; i < PEERS_PER_SET; i++) {
            homePeers.add(new PeerAddress("cloud1-" + i, "127.0.0.1", ports[p++], ports[p++]));
        }
        for (int i = 0; i < PEERS_PER_SET; i++) {
            mirrorPeers.add(new PeerAddress("cloud3-" + i, "127.0.0.1", ports[p++], ports[p++]));
        }
        // A third cloud, for the move-mirror case. Named cloud4 rather than cloud2 so the test
        // does not imply the deployment's own set naming.
        thirdPeers = new ArrayList<>();
        for (int i = 0; i < PEERS_PER_SET; i++) {
            thirdPeers.add(new PeerAddress("cloud4-" + i, "127.0.0.1", ports[p++], ports[p++]));
        }
        home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0, homeSeq, homePeers);
        // Not installed yet: this is what dup will add.
        mirrorSpec = new ReplicaSet("cloud3", ReplicaSet.Role.MIRROR, 0, mirrorSeq, mirrorPeers);

        homeSequencer = new SequencerServer(portOf(homeSeq), 0, 0).start();
        mirrorSequencer = new SequencerServer(portOf(mirrorSeq), 0, 0).start();
        thirdSequencer = new SequencerServer(portOf(thirdSeq), 0, 0).start();

        store = new LayoutStore(zk.getConnectString(), STREAM, SHARD);
        admin = new CorfuAdmin(store, false, STREAM, SHARD);
        admin.createStream(List.of(home));

        startSet(home, admin.current());
        awaitReadyLeaders(1);
    }

    @AfterEach
    void tearDown() throws Exception {
        servers.forEach(CorfuServer::close);
        servers.clear();
        if (homeSequencer != null) {
            homeSequencer.close();
        }
        if (mirrorSequencer != null) {
            mirrorSequencer.close();
        }
        if (thirdSequencer != null) {
            thirdSequencer.close();
        }
        if (store != null) {
            store.close();
        }
        if (zk != null) {
            zk.close();
        }
    }

    /**
     * dup then move, with a single appender running across both, which is the shape of
     * the Fig 11 experiment (artifact/experiments/fig11).
     */
    @Test
    @Timeout(value = 8, unit = TimeUnit.MINUTES)
    void dupThenMoveKeepsTheLogIntact() throws Exception {
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        List<byte[]> sent = new ArrayList<>();

        // --- before any mirror exists: a single-set chain ---
        appendBatch(appender, sent, 0);
        assertEquals(BATCH - 1, sent.size() - 1);

        // --- dup: add the mirror at the current tail ---
        ReconfigReport dup = admin.dup(mirrorSpec);
        assertEquals(0, dup.oldEpoch());
        assertEquals(1, dup.newEpoch());
        assertEquals(BATCH, dup.recoveredTail(),
                "the recovered tail should be one past everything written so far");
        assertTrue(dup.totalMs() >= 0);

        Layout afterDup = admin.current();
        ReplicaSet mirror = afterDup.byName("cloud3");
        assertNotNull(mirror, "dup must add the mirror set");
        assertEquals(BATCH, mirror.startPosition(),
                "a duplicated set starts empty at the join point, with no backfill");
        assertEquals("cloud3", afterDup.chainTail().name(), "the mirror becomes the chain tail");

        startSet(mirrorSpec, afterDup);
        awaitReadyLeaders(2);

        // The appender was never restarted: it discovers the new epoch by being rejected.
        appendBatch(appender, sent, BATCH);
        assertEquals(1, layouts.current().epoch(), "client should have moved to epoch 1");

        // Positions below the join point are genuinely absent from the mirror, not holes.
        for (CorfuServer server : serversOf("cloud3")) {
            assertNull(server.stateMachine().entryAt(0),
                    server.address().id() + " should hold nothing before its start position");
        }

        // --- move: swap the roles, which relocates the sequencer with them ---
        ReconfigReport move = admin.move();
        assertEquals(1, move.oldEpoch());
        assertEquals(2, move.newEpoch());

        Layout afterMove = admin.current();
        assertEquals("cloud3", afterMove.home().name(), "the mirror takes over as home");
        assertEquals("cloud1", afterMove.chainTail().name(), "the old home becomes the chain tail");
        assertEquals(mirrorSpec.sequencerEndpoint(), afterMove.sequencerEndpoint(),
                "the sequencer must relocate with the home role");

        appendBatch(appender, sent, 2 * BATCH);
        appender.close();
        assertEquals(2, layouts.current().epoch());

        // Every replica should agree about who the tail is now.
        awaitChainTail("cloud1");

        // --- nothing was lost or duplicated across either reconfiguration ---
        List<SkyLogConsumerRecord> read = drain(layouts, "cloud1", sent.size());
        assertEquals(sent.size(), read.size(),
                "every append the client was told succeeded must be readable");
        for (int i = 0; i < sent.size(); i++) {
            assertArrayEquals(sent.get(i), read.get(i).getPayloads(),
                    "payload changed at index " + i);
        }

        // --- the measurement artifact the experiment collects ---
        File csv = new File(tempDir.toFile(), "corfu_reconfig.csv");
        dup.appendTo(csv);
        move.appendTo(csv);
        List<String> lines = Files.readAllLines(csv.toPath());
        assertEquals(3, lines.size(), "header plus one row per reconfiguration");
        assertTrue(lines.get(0).startsWith("op,startedAtMillis,startedAt,oldEpoch,newEpoch"),
                "header was " + lines.get(0));

        // The wall clock is the point of these columns: without it the stall cannot be lined up
        // against the producer's per-second throughput series, which carries the same clock.
        String[] dupRow = lines.get(1).split(",");
        assertEquals("dup", dupRow[0]);
        assertTrue(Long.parseLong(dupRow[1]) >= dup.startedAtMillis(),
                "row must carry the reconfiguration's start time");
        assertEquals("0", dupRow[3], "old epoch");
        assertEquals("1", dupRow[4], "new epoch");

        String[] moveRow = lines.get(2).split(",");
        assertEquals("move", moveRow[0]);
        assertEquals("1", moveRow[3]);
        assertEquals("2", moveRow[4]);
        assertTrue(Long.parseLong(moveRow[1]) >= Long.parseLong(dupRow[1]),
                "the move happened after the dup");
    }

    /**
     * Relocating the mirror to a third cloud: what the Fig 11 experiment measures.
     *
     * <p>The properties that matter are that home does not move, that the sequencer therefore does
     * not move either, and that the log written before the reconfiguration is still intact and
     * readable from home afterwards.
     */
    @Test
    @Timeout(value = 8, unit = TimeUnit.MINUTES)
    void moveMirrorRelocatesTheMirrorAndLeavesTheSequencerAlone() throws Exception {
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        List<byte[]> sent = new ArrayList<>();

        admin.dup(mirrorSpec);
        startSet(mirrorSpec, admin.current());
        awaitReadyLeaders(2);

        appendBatch(appender, sent, 0);
        Layout before = admin.current();
        String sequencerBefore = before.sequencerEndpoint();
        assertEquals("cloud3", before.mirror().name());

        // A third cloud, standing in for utah.
        ReplicaSet third = new ReplicaSet("cloud4", ReplicaSet.Role.MIRROR, 0,
                thirdSeq, thirdPeers);
        ReconfigReport report = admin.moveMirror(third);
        startSet(third, admin.current());
        awaitReadyLeaders(3);

        Layout after = admin.current();
        assertEquals("cloud1", after.home().name(), "home must not move");
        assertEquals(sequencerBefore, after.sequencerEndpoint(),
                "a move-mirror must leave the sequencer where it is -- that is what makes it "
                        + "cheaper than a role swap");
        assertEquals("cloud4", after.mirror().name(), "the mirror is now the third cloud");
        assertNull(after.byName("cloud3"), "the outgoing mirror leaves the layout");
        assertEquals(sent.size(), after.mirror().startPosition(),
                "the incoming mirror joins empty at the seal point, with no data copied");
        assertTrue(report.totalMs() >= 0);
        assertTrue(report.startedAtMillis() > 0, "the report must carry a wall clock to line the "
                + "stall up against the producer's throughput series");

        // The client was never restarted; it discovers the new epoch by being rejected.
        appendBatch(appender, sent, BATCH);
        appender.close();

        // Nothing written before the reconfiguration was lost, and home still has all of it.
        List<SkyLogConsumerRecord> read = drain(layouts, "cloud1", sent.size());
        assertEquals(sent.size(), read.size(), "records went missing across the move-mirror");
        for (int i = 0; i < sent.size(); i++) {
            assertArrayEquals(sent.get(i), read.get(i).getPayloads(),
                    "payload changed at index " + i);
        }
    }

    /** A dup cannot be applied twice; the layout is the authority on what already exists. */
    @Test
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    void dupRejectsASetThatIsAlreadyPresent() throws Exception {
        admin.dup(mirrorSpec);
        try {
            admin.dup(mirrorSpec);
            throw new AssertionError("expected the second dup to be refused");
        } catch (IllegalStateException expected) {
            assertTrue(expected.getMessage().contains("already in the layout"));
        }
    }

    // ------------------------------------------------------------------

    /**
     * Appends BATCH records, tolerating appends refused because a reconfiguration sealed the epoch.
     *
     * <p>Refused appends are not retried -- see CorfuAppender#attempt -- so the first append after
     * a reconfiguration is the one that discovers the seal and is lost. It is counted rather than
     * hidden, and everything after it must succeed and stay dense.
     */
    private int appendBatch(CorfuAppender appender, List<byte[]> sent, int base) throws Exception {
        int refused = 0;
        long previous = -1;
        for (int i = 0; i < BATCH; i++) {
            byte[] payload = payload(128, base + i);
            long position = appender.send(payload).get();
            if (position == -2L) {
                refused++;
                assertTrue(refused <= 1,
                        "only the append that discovers the seal should be refused, got " + refused);
                continue;
            }
            assertTrue(position >= 0, "unexpected failure: " + position);
            if (previous >= 0) {
                assertEquals(previous + 1, position, "positions must stay dense after resuming");
            }
            previous = position;
            sent.add(payload);
        }
        return refused;
    }

    private void startSet(ReplicaSet set, Layout layout) throws Exception {
        for (PeerAddress peer : set.peers()) {
            servers.add(new CorfuServer(STREAM, SHARD, layout, set.name(), peer.id(),
                    new File(tempDir.toFile(), peer.id()))
                    .watchLayout(store)
                    .start());
        }
    }

    private List<CorfuServer> serversOf(String setName) {
        List<CorfuServer> out = new ArrayList<>();
        for (CorfuServer s : servers) {
            if (s.stateMachine().setName().equals(setName)) {
                out.add(s);
            }
        }
        return out;
    }

    private void awaitReadyLeaders(int expected) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            long ready = servers.stream().filter(s -> s.stateMachine().isLeaderReady()).count();
            if (ready >= expected) {
                return;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("expected " + expected + " ready leaders");
    }

    /** Servers pick up a role change by polling, so give the watcher a moment. */
    private void awaitChainTail(String setName) throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            boolean settled = servers.stream().allMatch(s ->
                    s.stateMachine().isChainTail() == s.stateMachine().setName().equals(setName));
            if (settled) {
                return;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("replicas did not agree that " + setName + " is the tail");
    }

    private List<SkyLogConsumerRecord> drain(ZkLayoutSource layouts, String cloud, int expected) {
        CorfuReader reader = new CorfuReader(STREAM, SHARD, layouts, cloud, 0);
        try {
            List<SkyLogConsumerRecord> out = new ArrayList<>(expected);
            long deadline = System.currentTimeMillis() + 120_000;
            while (out.size() < expected && System.currentTimeMillis() < deadline) {
                reader.read(1000, 0).forEach(out::add);
            }
            return out;
        } finally {
            reader.close();
        }
    }

    private static int portOf(String endpoint) {
        return Integer.parseInt(endpoint.substring(endpoint.indexOf(':') + 1));
    }

    private static byte[] payload(int size, int index) {
        byte[] payload = new byte[size];
        ByteBuffer.wrap(payload).putLong(1_700_000_000_000L + index);
        for (int i = 8; i < size; i++) {
            payload[i] = (byte) ('a' + (index + i) % 26);
        }
        return payload;
    }

}
