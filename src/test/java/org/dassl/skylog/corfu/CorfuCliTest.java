package org.dassl.skylog.corfu;

import org.apache.curator.test.TestingServer;
import org.dassl.skylog.corfu.admin.CorfuCli;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutStore;
import org.dassl.skylog.corfu.layout.ReplicaSet;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Exercises the command line the benchmark scripts actually invoke.
 *
 * <p>The Java API is covered by {@link CorfuAdminTest}; what is unverified without this is the
 * argument plumbing in between -- peer-spec parsing, the optional mirror arguments, option names.
 * A mistake there compiles fine and only shows up on the cluster, which is the expensive place to
 * find it. The peer strings below are exactly the form {@code corfu_peers_spec} in
 * {@code common.sh} emits.
 */
class CorfuCliTest {

    private static final String STREAM = "bench-data";

    private TestingServer zk;
    private SequencerServer homeSequencer;
    private SequencerServer mirrorSequencer;
    private String homeSeq;
    private String mirrorSeq;
    private String homePeers;
    private String mirrorPeers;
    private final List<CorfuServer> servers = new ArrayList<>();
    private Path tempDir;

    @BeforeEach
    void setUp(@TempDir Path tempDir) throws Exception {
        this.tempDir = tempDir;
        zk = new TestingServer(true);
        int[] ports = TestPorts.allocate(14);
        int p = 0;
        homeSeq = "127.0.0.1:" + ports[p++];
        mirrorSeq = "127.0.0.1:" + ports[p++];
        homeSequencer = new SequencerServer(portOf(homeSeq), 0, 0).start();
        mirrorSequencer = new SequencerServer(portOf(mirrorSeq), 0, 0).start();

        StringBuilder home = new StringBuilder();
        StringBuilder mirror = new StringBuilder();
        // One peer per set: enough to exercise sealing, which now rides each set's log and so
        // needs a live group to answer.
        for (int i = 0; i < 1; i++) {
            home.append(i > 0 ? "," : "")
                    .append("cloud1-").append(i).append("@127.0.0.1:")
                    .append(ports[p++]).append(":").append(ports[p++]);
        }
        for (int i = 0; i < 1; i++) {
            mirror.append(i > 0 ? "," : "")
                    .append("cloud3-").append(i).append("@127.0.0.1:")
                    .append(ports[p++]).append(":").append(ports[p++]);
        }
        homePeers = home.toString();
        mirrorPeers = mirror.toString();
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
        if (zk != null) {
            zk.close();
        }
    }

    /** What the Fig 10 experiment does: install the whole chain at epoch 0. */
    @Test
    @Timeout(value = 2, unit = TimeUnit.MINUTES)
    void createWithMirrorInstallsBothSetsAtEpochZero() throws Exception {
        CorfuCli.main(new String[]{
                "create", "-s", STREAM, "-z", zk.getConnectString(),
                "--set", "cloud1", "--sequencer", homeSeq, "--peers", homePeers,
                "--mirror-set", "cloud3", "--mirror-sequencer", mirrorSeq,
                "--mirror-peers", mirrorPeers});

        try (LayoutStore store = new LayoutStore(zk.getConnectString(), STREAM, 0)) {
            Layout layout = store.readCurrent();
            assertNotNull(layout);
            assertEquals(0, layout.epoch(), "a steady-state run must not start mid-reconfiguration");
            assertEquals(2, layout.sets().size());
            assertEquals("cloud1", layout.home().name());
            assertEquals("cloud3", layout.chainTail().name());
            assertEquals(homeSeq, layout.sequencerEndpoint());

            ReplicaSet home = layout.byName("cloud1");
            assertEquals(1, home.peers().size(), "peer spec should parse to a peer list");
            assertEquals("cloud1-0", home.peers().get(0).id());
            assertEquals("127.0.0.1", home.peers().get(0).host());
            assertEquals(mirrorSeq, layout.byName("cloud3").sequencerEndpoint());
        }
    }

    /** What the Fig 11 experiment does: start home-only, then dup, then move. */
    @Test
    @Timeout(value = 3, unit = TimeUnit.MINUTES)
    void createThenDupThenMoveThroughTheCli() throws Exception {
        String zkConnect = zk.getConnectString();
        CorfuCli.main(new String[]{
                "create", "-s", STREAM, "-z", zkConnect,
                "--set", "cloud1", "--sequencer", homeSeq, "--peers", homePeers});

        try (LayoutStore store = new LayoutStore(zkConnect, STREAM, 0)) {
            assertEquals(1, store.readCurrent().sets().size(), "create without a mirror");

            // Sealing is a command in the set's log, so the set has to be live to answer it.
            startSet(store.readCurrent(), "cloud1");

            CorfuCli.main(new String[]{
                    "dup", "-s", STREAM, "-z", zkConnect,
                    "--set", "cloud3", "--sequencer", mirrorSeq, "--peers", mirrorPeers});

            Layout afterDup = store.readCurrent();
            assertEquals(1, afterDup.epoch());
            assertEquals("cloud3", afterDup.chainTail().name());
            assertNotNull(afterDup.byName("cloud3"));

            startSet(store.readCurrent(), "cloud3");
            CorfuCli.main(new String[]{"move", "-s", STREAM, "-z", zkConnect});

            Layout afterMove = store.readCurrent();
            assertEquals(2, afterMove.epoch());
            assertEquals("cloud3", afterMove.home().name(), "the mirror takes over as home");
            assertEquals(mirrorSeq, afterMove.sequencerEndpoint(),
                    "the sequencer must relocate with the home role");
            assertEquals("cloud1", afterMove.chainTail().name());

            CorfuCli.main(new String[]{"status", "-s", STREAM, "-z", zkConnect});
        }
    }

    /** Starts the peers of one set and waits until the group can accept a command. */
    private void startSet(Layout layout, String setName) throws Exception {
        for (var peer : layout.byName(setName).peers()) {
            servers.add(new CorfuServer(STREAM, 0, layout, setName, peer.id(),
                    new File(tempDir.toFile(), peer.id())).start());
        }
        long deadline = System.currentTimeMillis() + 30_000;
        while (System.currentTimeMillis() < deadline) {
            boolean ready = servers.stream()
                    .filter(s -> s.stateMachine().setName().equals(setName))
                    .anyMatch(s -> s.stateMachine().isLeaderReady());
            if (ready) {
                return;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("set " + setName + " never became ready");
    }

    private static int portOf(String endpoint) {
        return Integer.parseInt(endpoint.substring(endpoint.indexOf(':') + 1));
    }
}
