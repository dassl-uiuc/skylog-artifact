package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.dassl.skylog.corfu.client.CorfuAppender;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.layout.StaticLayoutSource;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.sequencer.SequencerServer;
import org.dassl.skylog.corfu.server.CorfuServer;
import org.dassl.skylog.corfu.server.StorageEngine;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * What a home-cloud reader is allowed to see, with and without the chain tail's commit mark.
 *
 * <p>A Corfu append is complete only at the chain tail, so a home replica holding an entry knows
 * it was accepted <i>here</i> and nothing more -- the mirror may never have received it. The two
 * modes differ in whether the reader waits to be told:
 *
 * <ul>
 *   <li>{@code committed} bounds a home reader by the mark the tail pushes upstream. Correct, and
 *       it costs one WAN one-way in visibility.
 *   <li>{@code local} bounds it by the home replica's own contiguous prefix and ignores the mark
 *       entirely. Faster to become visible, and <b>not correct</b>: it can surface a record the
 *       mirror never received, which a reader could then checkpoint past.
 * </ul>
 *
 * <p>{@code local} exists as an ablation -- it is the upper bound on what local reads could give
 * if global durability were free -- so this test pins the difference rather than asserting the
 * mode is safe. Nothing here says {@code local} is correct; it says exactly how it is not.
 */
@Timeout(value = 4, unit = TimeUnit.MINUTES)
class ReadConsistencyTest {

    private static final String STREAM = "bench-data";
    private static final int SHARD = 0;

    private SequencerServer sequencer;
    private CorfuServer server;
    private StaticLayoutSource layoutSource;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        int[] ports = TestPorts.allocate(3);
        PeerAddress peer = new PeerAddress("cloud1-0", "127.0.0.1", ports[1], ports[2]);
        ReplicaSet home = new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                "127.0.0.1:" + ports[0], List.of(peer));

        // A mirror the layout names but that is never started. That is the point: this home
        // replica is not the chain tail, so no commit mark will ever reach it, which is the
        // steady state of a home reader that is ahead of the WAN.
        ReplicaSet mirror = new ReplicaSet("cloud3", ReplicaSet.Role.MIRROR, 0,
                "127.0.0.1:" + ports[0], List.of(
                        new PeerAddress("cloud3-0", "127.0.0.1", 1, 2)));

        Layout layout = new Layout(0, List.of(home, mirror));
        layoutSource = new StaticLayoutSource(layout);

        sequencer = new SequencerServer(ports[0], 0, 0).start();
        server = new CorfuServer(STREAM, SHARD, layout, "cloud1", "cloud1-0",
                new File(tempDir.toFile(), "raft")).start();

        long deadline = System.currentTimeMillis() + 60_000;
        while (!server.stateMachine().isLeaderReady() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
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

    /** Writes to the home set only, which is what a client does before the mirror hop. */
    private void appendToHomeOnly(int records) throws Exception {
        // The layout names a mirror that is not running, so a full chain append would block on it.
        // Writing through the appender against a home-only view keeps this test about the read
        // bound rather than about the write path.
        Layout homeOnly = new Layout(0, List.of(
                new ReplicaSet("cloud1", ReplicaSet.Role.HOME, 0,
                        layoutSource.current().home().sequencerEndpoint(),
                        layoutSource.current().home().peers())));
        CorfuAppender appender = new CorfuAppender(STREAM, SHARD,
                new StaticLayoutSource(homeOnly), "client-0");
        try {
            for (int i = 0; i < records; i++) {
                byte[] payload = new byte[128];
                payload[0] = (byte) i;
                assertTrue(appender.send(payload).get() >= 0, "append " + i + " should succeed");
            }
        } finally {
            appender.close();
        }
    }

    /**
     * The difference, stated as directly as it can be: with the same log and no mark from the
     * tail, {@code local} exposes everything the home replica holds and {@code committed} exposes
     * nothing.
     */
    @Test
    void localExposesWhatCommittedWithholdsUntilTheTailReports() throws Exception {
        final int records = 50;
        appendToHomeOnly(records);

        StorageEngine engine = server.stateMachine();
        assertEquals(records - 1, engine.maxContiguous(),
                "the home replica should hold every record it accepted");

        // This replica is not the chain tail and no mark has arrived, so committed reads are
        // pinned below the start of the log.
        assertEquals(-1, engine.highestReadable(true),
                "committed reads must wait for the tail to report, and it never has");
        assertEquals(records - 1, engine.highestReadable(false),
                "local reads ignore the mark and expose the whole local prefix");

        List<Entry> local = new ArrayList<>();
        engine.readRange(0, 1000, 1 << 20, false, local);
        assertEquals(records, local.size(), "a local read should return everything held here");

        List<Entry> committed = new ArrayList<>();
        engine.readRange(0, 1000, 1 << 20, true, committed);
        assertTrue(committed.isEmpty(),
                "a committed read has nothing it is allowed to return yet");
    }

    /** As the tail reports progress, committed reads advance to it and no further. */
    @Test
    void committedReadsFollowTheMarkWhileLocalReadsRunAhead() throws Exception {
        final int records = 50;
        appendToHomeOnly(records);
        StorageEngine engine = server.stateMachine();

        engine.observeCommitMark(19);
        assertEquals(19, engine.highestReadable(true),
                "committed reads stop exactly at the mark the tail reported");
        assertEquals(records - 1, engine.highestReadable(false),
                "local reads are unaffected by the mark");

        List<Entry> committed = new ArrayList<>();
        engine.readRange(0, 1000, 1 << 20, true, committed);
        assertEquals(20, committed.size(), "positions 0..19 are durable at the tail");

        // The mark is monotonic: a late or out-of-order report must not walk it backwards.
        engine.observeCommitMark(5);
        assertEquals(19, engine.highestReadable(true), "the mark must never go backwards");

        engine.observeCommitMark(records - 1);
        assertEquals(records - 1, engine.highestReadable(true),
                "once the tail has it all, the two modes agree");
        assertEquals(engine.highestReadable(false), engine.highestReadable(true),
                "which is the only state in which local reads are also correct");
    }

    /**
     * Neither mode may cross a gap. Local skips the tail's mark, not the contiguity rule -- a
     * reader that could see past a hole might checkpoint over a record still in flight.
     */
    @Test
    void neitherModeReadsPastAGap() throws Exception {
        appendToHomeOnly(10);
        StorageEngine engine = server.stateMachine();
        engine.observeCommitMark(Long.MAX_VALUE / 2);

        // Burn a token so position 10 is handed out and never written, then write 11.
        io.grpc.ManagedChannel channel = io.grpc.ManagedChannelBuilder
                .forAddress("127.0.0.1",
                        Integer.parseInt(layoutSource.current().sequencerEndpoint().split(":")[1]))
                .usePlaintext().build();
        try {
            org.dassl.skylog.corfu.proto.SequencerGrpc.newBlockingStub(channel)
                    .nextToken(org.dassl.skylog.corfu.proto.TokenRequest.newBuilder()
                            .setId(org.dassl.skylog.corfu.proto.StreamId.newBuilder()
                                    .setStream(STREAM).setShard(SHARD))
                            .setEpoch(0).setClientId("burner").build());
        } finally {
            channel.shutdownNow();
        }
        appendToHomeOnly(1);   // takes position 11, leaving 10 as a gap

        assertEquals(9, engine.highestReadable(false),
                "a local read must still stop below the gap at 10");
        assertEquals(9, engine.highestReadable(true),
                "and so must a committed read, however high the mark");
        assertTrue(engine.isHole(10), "10 was handed out and abandoned");
    }
}
