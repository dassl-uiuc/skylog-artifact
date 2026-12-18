package org.dassl.skylog.corfu;

import org.apache.curator.test.TestingServer;
import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutStore;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.ZkLayoutSource;
import org.dassl.skylog.corfu.proto.ActivateRequest;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The real chain: two replica sets of three peers each, a layout in ZooKeeper, and the sequencer,
 * all in this JVM on ephemeral ports.
 *
 * <p>This is where the properties that matter across clouds get checked -- that every replica in
 * both sets ends up byte-identical, that a sealed epoch actually shuts old clients out, and that a
 * reconfiguration loses nothing.
 */
class CorfuChainTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;
    private static final int PEERS_PER_SET = 3;

    private TestingServer zk;
    private LayoutStore store;
    private SequencerServer sequencer;         // cloud1, active at epoch 0
    private SequencerServer mirrorSequencer;   // cloud3, idle until a move promotes it
    private final List<CorfuServer> servers = new ArrayList<>();
    private Layout layout;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {

        zk = new TestingServer(true);

        int[] ports = TestPorts.allocate(2 + 2 * PEERS_PER_SET * 2);
        int p = 0;
        int seqPort = ports[p++];
        int mirrorSeqPort = ports[p++];

        List<PeerAddress> homePeers = new ArrayList<>();
        List<PeerAddress> mirrorPeers = new ArrayList<>();
        for (int i = 0; i < PEERS_PER_SET; i++) {
            homePeers.add(new PeerAddress("cloud1-" + i, "127.0.0.1", ports[p++], ports[p++]));
        }
        for (int i = 0; i < PEERS_PER_SET; i++) {
            mirrorPeers.add(new PeerAddress("cloud3-" + i, "127.0.0.1", ports[p++], ports[p++]));
        }

        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + seqPort, homePeers);
        ReplicaSet mirror = new ReplicaSet("cloud3", ReplicaSet.Role.MIRROR, 0,
                "127.0.0.1:" + mirrorSeqPort, mirrorPeers);
        layout = new Layout(0, List.of(home, mirror));

        store = new LayoutStore(zk.getConnectString(), STREAM, SHARD);
        store.install(layout);

        sequencer = new SequencerServer(seqPort, 0, 0).start();
        mirrorSequencer = new SequencerServer(mirrorSeqPort, 0, 0).start();
        startSet(home, tempDir);
        startSet(mirror, tempDir);   // the mirror is the chain tail
        awaitLeaders();
    }

    private void startSet(ReplicaSet set, Path tempDir) throws Exception {
        for (PeerAddress peer : set.peers()) {
            servers.add(new CorfuServer(STREAM, SHARD, layout, set.name(), peer.id(),
                    new File(tempDir.toFile(), peer.id())).start());
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        servers.forEach(CorfuServer::close);
        servers.clear();
        if (sequencer != null) {
            sequencer.close();
        }
        if (mirrorSequencer != null) {
            mirrorSequencer.close();
        }
        if (store != null) {
            store.close();
        }
        if (zk != null) {
            zk.close();
        }
    }

    /**
     * The core replication guarantee: after the chain accepts an append, all six replicas hold the
     * same bytes at that position. If Raft were only reaching a majority and we read the wrong
     * replica, or if the two sets diverged, this is what would catch it.
     */
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void everyReplicaInBothSetsHoldsIdenticalBytes() throws Exception {
        final int records = 500;
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");

        List<byte[]> sent = new ArrayList<>(records);
        for (int i = 0; i < records; i++) {
            byte[] payload = payload(512, i);
            sent.add(payload);
            assertEquals(i, appender.send(payload).get(), "positions must be dense from zero");
        }
        appender.close();

        awaitApplied(records - 1);

        for (CorfuServer server : servers) {
            String who = server.address().id();
            assertEquals(records - 1, server.stateMachine().maxContiguous(),
                    who + " is missing positions");
            for (int i = 0; i < records; i++) {
                Entry entry = server.stateMachine().entryAt(i);
                assertNotNull(entry, who + " has no entry at " + i);
                assertArrayEquals(sent.get(i), entry.getPayload().toByteArray(),
                        who + " disagrees at position " + i);
            }
        }
    }

    /** Both consumers read their own cloud, and both see the whole log. */
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void readersInBothCloudsSeeTheSameLog() throws Exception {
        final int records = 300;
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        for (int i = 0; i < records; i++) {
            assertEquals(i, appender.send(payload(256, i)).get());
        }
        appender.close();
        awaitApplied(records - 1);

        for (String cloud : List.of("cloud1", "cloud3")) {
            List<SkyLogConsumerRecord> read = drain(layouts, cloud, records);
            assertEquals(records, read.size(), "reader on " + cloud + " came up short");
            for (int i = 0; i < records; i++) {
                assertEquals(i, read.get(i).getOffset());
                assertArrayEquals(payload(256, i), read.get(i).getPayloads(),
                        "payload mismatch on " + cloud + " at " + i);
            }
        }
    }

    /**
     * Sealing an epoch must actually shut out a client still running on the old layout, or a
     * reconfiguration could admit two different values at one position.
     */
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void sealedEpochRejectsWritesFromAStaleClient() throws Exception {
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender stale = new CorfuAppender(STREAM, SHARD, layouts, "client-stale");
        assertEquals(0, stale.send(payload(64, 0)).get());

        // Seal every replica at epoch 1 without installing a layout for it, so the client has
        // nowhere to advance to.
        long sealedAt = sealAll(1);

        long result = stale.send(payload(64, 1)).get();
        stale.close();

        assertEquals(-2L, result,
                "a write at a sealed epoch must be refused, not accepted at some position");
        for (CorfuServer server : servers) {
            assertEquals(sealedAt, server.stateMachine().maxWritten(),
                    server.address().id() + " accepted a write after being sealed");
        }
    }

    /**
     * Seal, install the next epoch, activate the sequencer, and the client should resume by itself
     * without losing anything already written. This is the mechanism the dup and move experiments
     * are built on, and the stall it produces is the cost being measured.
     */
    @Test
    @Timeout(value = 5, unit = TimeUnit.MINUTES)
    void reconfigurationKeepsWrittenRecordsAndClientsResume() throws Exception {
        final int before = 100;
        ZkLayoutSource layouts = new ZkLayoutSource(store, false);
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        for (int i = 0; i < before; i++) {
            assertEquals(i, appender.send(payload(128, i)).get());
        }

        // The reconfiguration, in the order CorfuAdmin will drive it.
        long maxWritten = sealAll(1);
        long newTail = maxWritten + 1;
        sequencer.service().activate(ActivateRequest.newBuilder()
                .setNewEpoch(1).setTail(newTail).build(), new NoopObserver<>());
        store.install(layout.next(layout.sets()));

        // No client restart: it discovers the new epoch by being rejected, then rebinds. The
        // append that discovers it is refused rather than retried, so exactly one is lost.
        final int after = 100;
        int refused = 0;
        for (int i = 0; i < after; i++) {
            long position = appender.send(payload(128, 1000 + i)).get();
            if (position == -2L) {
                refused++;
                continue;
            }
            assertTrue(position >= newTail,
                    "post-reconfiguration append should land at or above the recovered tail "
                            + newTail + ", got " + position);
        }
        assertEquals(1, refused,
                "exactly the append that discovered the seal should be refused");
        appender.close();
        assertEquals(1, layouts.current().epoch(), "client should be on the new epoch");

        // Nothing written before the seal was lost.
        awaitApplied(before - 1);
        for (CorfuServer server : servers) {
            for (int i = 0; i < before; i++) {
                Entry entry = server.stateMachine().entryAt(i);
                assertNotNull(entry, server.address().id() + " lost position " + i);
                assertArrayEquals(payload(128, i), entry.getPayload().toByteArray(),
                        server.address().id() + " corrupted position " + i);
            }
        }
    }

    // ------------------------------------------------------------------

    /** Seals every replica and returns the highest position written anywhere. */
    private long sealAll(long newEpoch) {
        long maxWritten = -1;
        for (CorfuServer server : servers) {
            long[] tails = server.stateMachine().seal(newEpoch);
            maxWritten = Math.max(maxWritten, tails[0]);
        }
        return maxWritten;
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

    /** Followers apply asynchronously, so give every replica a chance to catch up. */
    private void awaitApplied(long position) throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            boolean all = servers.stream()
                    .allMatch(s -> s.stateMachine().maxContiguous() >= position);
            if (all) {
                return;
            }
            Thread.sleep(50);
        }
        StringBuilder detail = new StringBuilder();
        for (CorfuServer s : servers) {
            detail.append("\n  ").append(s.address().id())
                    .append(" contiguous=").append(s.stateMachine().maxContiguous())
                    .append(" maxWritten=").append(s.stateMachine().maxWritten())
                    .append(" minEpoch=").append(s.stateMachine().minEpoch());
        }
        throw new IllegalStateException(
                "replicas did not reach position " + position + " in time:" + detail);
    }

    /**
     * Both groups need a leader that has committed its initial entry; LEADER state alone is not
     * enough, since appends in that window fail with LeaderNotReadyException.
     */
    private void awaitLeaders() throws Exception {
        long deadline = System.currentTimeMillis() + 60_000;
        while (System.currentTimeMillis() < deadline) {
            long ready = servers.stream()
                    .filter(s -> s.stateMachine().isLeaderReady())
                    .count();
            if (ready == 2) {
                return;   // exactly one ready leader per set
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("both replica sets did not elect a ready leader in time");
    }

    private static byte[] payload(int size, int index) {
        byte[] payload = new byte[size];
        ByteBuffer.wrap(payload).putLong(1_700_000_000_000L + index);
        for (int i = 8; i < size; i++) {
            payload[i] = (byte) ('a' + (index + i) % 26);
        }
        return payload;
    }


    private static final class NoopObserver<T> implements io.grpc.stub.StreamObserver<T> {
        @Override
        public void onNext(T value) {
        }

        @Override
        public void onError(Throwable t) {
        }

        @Override
        public void onCompleted() {
        }
    }
}
