package org.dassl.skylog.corfu;

import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.StaticLayoutSource;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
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
 * End-to-end Corfu on one node: sequencer, a single-peer Ratis group, and the real
 * appender/reader, all in this JVM.
 *
 * <p>Named {@code *Test} rather than {@code *IT} deliberately: the failsafe execution in this
 * pom has no matching includes, so an {@code *IT} class would silently never run.
 */
class CorfuSingleNodeTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;

    private SequencerServer sequencer;
    private CorfuServer server;
    private Layout layout;
    private LayoutSource layoutSource;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        int[] ports = TestPorts.allocate(3);
        int seqPort = ports[0];
        int raftPort = ports[1];
        int grpcPort = ports[2];

        PeerAddress peer = new PeerAddress("cloud1-0", "127.0.0.1", raftPort, grpcPort);
        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + seqPort, List.of(peer));
        layout = new Layout(0, List.of(home));
        layoutSource = new StaticLayoutSource(layout);

        sequencer = new SequencerServer(seqPort, 0, 0).start();
        // Single set, so it is also the chain tail: a read here is complete by definition.
        server = new CorfuServer(STREAM, SHARD, layout, "cloud1", "cloud1-0",
                new File(tempDir.toFile(), "raft")).start();

        awaitLeader();
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.close();
        }
        if (sequencer != null) {
            sequencer.close();
        }
    }

    /**
     * The Phase 1 gate: positions dense from zero, payloads byte-identical including the 8-byte
     * timestamp prefix the end-to-end latency measurement depends on.
     */
    @Test
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    void appendsAreDenseAndReadBackVerbatim() throws Exception {
        final int records = 10_000;
        final int payloadSize = 256;

        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        List<byte[]> sent = new ArrayList<>(records);
        for (int i = 0; i < records; i++) {
            byte[] payload = payload(payloadSize, i);
            sent.add(payload);
            long position = appender.send(payload).get();
            assertEquals(i, position, "sequencer must hand out dense positions from zero");
        }
        appender.close();

        List<SkyLogConsumerRecord> read = drain(records);
        assertEquals(records, read.size());
        for (int i = 0; i < records; i++) {
            SkyLogConsumerRecord record = read.get(i);
            assertEquals(i, record.getOffset(), "offsets must be dense and in order");
            assertArrayEquals(sent.get(i), record.getPayloads(),
                    "payload must survive verbatim; anything wrapped around it corrupts "
                            + "the timestamp SkyLogConsumer parses from the first 8 bytes");
        }

        // The exact parse SkyLogConsumer does at :177.
        long embedded = ByteBuffer.wrap(read.get(0).getPayloads()).getLong();
        assertEquals(marker(0), embedded, "the 8-byte prefix must round-trip intact");
    }

    /**
     * SkyLogConsumer always calls {@code read(1000, 0)}, and at the benchmark's 4096-byte records
     * that is 4.1 MB -- past gRPC's 4 MB default. Without the raised limit this fails on the
     * cluster and nowhere else, so it is pinned here with the real payload size.
     */
    @Test
    @Timeout(value = 4, unit = TimeUnit.MINUTES)
    void readBatchExceedingGrpcDefaultMessageSize() throws Exception {
        final int records = 1_200;
        final int payloadSize = 4096;

        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layoutSource, "client-0");
        for (int i = 0; i < records; i++) {
            assertEquals(i, appender.send(payload(payloadSize, i)).get());
        }
        appender.close();

        CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
        try {
            List<SkyLogConsumerRecord> batch = new ArrayList<>();
            long deadline = System.currentTimeMillis() + 60_000;
            while (batch.isEmpty() && System.currentTimeMillis() < deadline) {
                reader.read(1000, 0).forEach(batch::add);
            }
            assertTrue(batch.size() > 1000 * 0.9,
                    "expected a full ~4 MB batch, got " + batch.size()
                            + " -- check maxInboundMessageSize on both channel and server");
            assertEquals(payloadSize, batch.get(0).getPayloads().length);
        } finally {
            reader.close();
        }
    }

    /** Write-once holds even without the sequencer, which is what keeps this faithful to Corfu. */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void secondWriteToATakenPositionIsRejected() throws Exception {
        CorfuAppender first = new CorfuAppender(STREAM, SHARD, layoutSource, "client-a");
        assertEquals(0, first.send(payload(64, 0)).get());
        first.close();

        // Re-point the sequencer at 0 so the next client is handed a position that is taken.
        sequencer.service().activate(
                org.dassl.skylog.corfu.proto.ActivateRequest.newBuilder()
                        .setNewEpoch(0).setTail(0).build(),
                new NoopObserver<>());

        CorfuAppender second = new CorfuAppender(STREAM, SHARD, layoutSource, "client-b");
        byte[] loserPayload = payload(64, 999);
        long result = second.send(loserPayload).get();
        second.close();

        // The collision is detected and the loser retries onto a fresh position -- which is
        // exactly the behaviour that lets Corfu run without a sequencer at all. What must never
        // happen is the second write landing *on top of* position 0.
        assertTrue(result > 0,
                "a colliding write should retry onto a new position, got " + result);

        List<SkyLogConsumerRecord> read = drain(2);
        assertEquals(2, read.size(), "both writes should be in the log, at different positions");
        assertEquals(0, read.get(0).getOffset());
        assertArrayEquals(payload(64, 0), read.get(0).getPayloads(),
                "the first writer's value must survive the collision, not be overwritten");
        assertArrayEquals(loserPayload, read.get(1).getPayloads(),
                "the retried write should be present at its new position");
        assertEquals(result, read.get(1).getOffset());
    }

    // ------------------------------------------------------------------

    private List<SkyLogConsumerRecord> drain(int expected) {
        CorfuReader reader = new CorfuReader(STREAM, SHARD, layoutSource, "cloud1", 0);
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

    /**
     * Waiting for LEADER state is not enough: a peer enters it before committing its initial
     * entry, and appends in that window fail with LeaderNotReadyException.
     */
    private void awaitLeader() throws Exception {
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            if (server.stateMachine().isLeaderReady()) {
                return;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("no ready Ratis leader within 30s");
    }

    /** Payload whose first 8 bytes carry a known marker, mirroring the benchmark's timestamp. */
    private static byte[] payload(int size, int index) {
        byte[] payload = new byte[size];
        ByteBuffer.wrap(payload).putLong(marker(index));
        for (int i = 8; i < size; i++) {
            payload[i] = (byte) ('a' + (index + i) % 26);
        }
        return payload;
    }

    private static long marker(int index) {
        return 1_700_000_000_000L + index;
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
