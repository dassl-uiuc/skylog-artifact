package org.dassl.skylog.corfu;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.client.CorfuReader;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.StaticLayoutSource;
import org.dassl.skylog.corfu.proto.SequencerGrpc;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.StreamId;
import org.dassl.skylog.corfu.proto.TokenReply;
import org.dassl.skylog.corfu.proto.TokenRequest;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A position that is handed out and never written.
 *
 * <p>This is not an exotic case: it happens whenever a client dies mid-append, and on every seal,
 * because sealing voids whatever position each in-flight client was holding. Without a fill the
 * log stops there permanently -- the contiguous prefix cannot advance past a gap, so every reader
 * blocks forever on a record that is never coming.
 */
class CorfuHoleFillTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;

    private SequencerServer sequencer;
    private CorfuServer server;
    private LayoutSource layouts;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        System.setProperty("corfu.hole.fill.timeout.ms", "200");

        int[] ports = TestPorts.allocate(3);
        PeerAddress peer = new PeerAddress("cloud1-0", "127.0.0.1", ports[1], ports[2]);
        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + ports[0], List.of(peer));
        Layout layout = new Layout(0, List.of(home));
        layouts = new StaticLayoutSource(layout);

        sequencer = new SequencerServer(ports[0], 0, 0).start();
        server = new CorfuServer(STREAM, SHARD, layout, "cloud1", "cloud1-0",
                new File(tempDir.toFile(), "raft")).start();

        long deadline = System.currentTimeMillis() + 30_000;
        while (!server.stateMachine().isLeaderReady() && System.currentTimeMillis() < deadline) {
            Thread.sleep(100);
        }
    }

    @AfterEach
    void tearDown() {
        System.clearProperty("corfu.hole.fill.timeout.ms");
        if (server != null) {
            server.close();
        }
        if (sequencer != null) {
            sequencer.close();
        }
    }

    /**
     * The whole point of hole filling: the reader must get past an abandoned position on its own,
     * without anyone intervening.
     */
    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void readerFillsAnAbandonedPositionAndMovesOn() throws Exception {
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        assertEquals(0, appender.send(payload(0)).get());

        // Burn a position without writing it: exactly what a client crashing mid-append leaves
        // behind, and what every seal leaves behind for each in-flight client.
        long abandoned = burnOnePosition();
        assertEquals(1, abandoned);

        // Writers carry on past the gap, so the log has entries beyond it.
        for (int i = 2; i <= 5; i++) {
            assertEquals(i, appender.send(payload(i)).get());
        }
        appender.close();

        // The prefix is stuck below the hole, which is correct: nothing past a gap may be exposed.
        assertEquals(0, server.stateMachine().maxContiguous(),
                "the contiguous prefix must stop at the gap");
        assertEquals(5, server.stateMachine().maxWritten());
        assertTrue(server.stateMachine().isHole(abandoned),
                "a position absent below maxWritten is a hole; if this is false the reader is "
                        + "never told to fill and blocks forever");

        CorfuReader reader = new CorfuReader(STREAM, SHARD, layouts, "cloud1", 0);
        List<SkyLogConsumerRecord> read = new ArrayList<>();
        try {
            long deadline = System.currentTimeMillis() + 60_000;
            while (read.size() < 6 && System.currentTimeMillis() < deadline) {
                reader.read(1000, 0).forEach(read::add);
            }
        } finally {
            reader.close();
        }

        assertEquals(6, read.size(), "reader did not get past the hole");
        for (int i = 0; i < 6; i++) {
            assertEquals(i, read.get(i).getOffset(), "positions must stay dense after a fill");
        }
        // The filled position surfaces as a null payload -- the repo's existing convention for a
        // suppressed record, which SkyLogConsumer already counts separately and skips.
        assertNull(read.get(1).getPayloads(), "the filled hole should carry no payload");
        assertEquals(5, server.stateMachine().maxContiguous(),
                "the prefix should run to the end once the hole is filled");
    }

    /** A gap that is merely in flight must not be filled out from under its writer. */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void aPositionNobodyHasPassedYetIsNotAHole() throws Exception {
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD, layouts, "client-0");
        assertEquals(0, appender.send(payload(0)).get());
        appender.close();

        long inFlight = burnOnePosition();
        assertFalse(server.stateMachine().isHole(inFlight),
                "nothing has been written beyond it, so it is simply not written yet");
        assertFalse(server.stateMachine().isHole(99),
                "a position far past the end of the log is not a hole either");
    }

    /**
     * Takes a position from the sequencer and never writes it -- which is all a crashing client
     * does, and all a seal does to every client holding one.
     */
    private long burnOnePosition() {
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress("127.0.0.1", sequencer.port())
                .usePlaintext()
                .build();
        try {
            TokenReply reply = SequencerGrpc.newBlockingStub(channel)
                    .nextToken(TokenRequest.newBuilder()
                            .setId(StreamId.newBuilder().setStream(STREAM).setShard(SHARD).build())
                            .setEpoch(layouts.current().epoch())
                            .setClientId("client-doomed")
                            .build());
            assertEquals(Status.OK, reply.getStatus());
            return reply.getPosition();
        } finally {
            channel.shutdownNow();
        }
    }

    private static byte[] payload(int index) {
        byte[] payload = new byte[64];
        java.nio.ByteBuffer.wrap(payload).putLong(1_700_000_000_000L + index);
        return payload;
    }
}
