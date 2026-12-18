package org.dassl.skylog.corfu.admin;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.corfu.client.SetClient;
import org.dassl.skylog.corfu.client.SetClients;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.client.RaftGroups;
import org.dassl.skylog.corfu.layout.LayoutStore;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.proto.ActivateRequest;
import org.dassl.skylog.corfu.proto.SealResult;
import org.dassl.skylog.corfu.proto.SequencerGrpc;
import org.dassl.skylog.corfu.proto.StateReply;
import org.dassl.skylog.corfu.proto.StateRequest;
import org.dassl.skylog.corfu.proto.StorageUnitGrpc;
import org.dassl.skylog.corfu.proto.StreamId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Drives Corfu reconfiguration: seal, recover the tail, install the next layout.
 *
 * <p>This is the auxiliary service half of Corfu's design. The data plane runs without consensus
 * because the sequencer fixes the order and storage is write-once; agreeing on *membership* is the
 * part that needs consensus, and that lives here, on top of ZooKeeper.
 *
 * <p>Reconfiguration is operator-triggered, matching how the repo already drives its outage and
 * migration experiments. There is no failure detector.
 */
public class CorfuAdmin implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorfuAdmin.class);

    private static final long SEAL_TIMEOUT_MS = 30_000;

    private final LayoutStore store;
    private final boolean ownsStore;
    private final String streamId;
    private final int shardId;
    private final StreamId streamKey;

    public CorfuAdmin(String zkConnect, String streamId, int shardId) {
        this(new LayoutStore(zkConnect, streamId, shardId), true, streamId, shardId);
    }

    public CorfuAdmin(LayoutStore store, boolean ownsStore, String streamId, int shardId) {
        this.store = store;
        this.ownsStore = ownsStore;
        this.streamId = streamId;
        this.shardId = shardId;
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
    }

    /** Installs the first layout. The stream does not exist until this succeeds. */
    public Layout createStream(List<ReplicaSet> sets) throws Exception {
        return createStream(sets, Layout.Engine.RAFT);
    }

    /**
     * Installs the first layout, naming the storage engine its sets use.
     *
     * <p>The engine belongs in the layout because that is where a client reads it: the benchmark
     * harness passes only {@code --mode corfu}, so a client learns which transport to speak from
     * the layout it was going to fetch anyway. A server takes the same choice from its own
     * node-local properties, and the two are expected to agree.
     */
    public Layout createStream(List<ReplicaSet> sets, Layout.Engine engine) throws Exception {
        Layout layout = new Layout(0, engine, sets);
        store.install(layout);
        LOGGER.info("created stream {}/{}: {}", streamId, shardId, layout);
        return layout;
    }

    public Layout current() throws Exception {
        Layout layout = store.readCurrent();
        if (layout == null) {
            throw new IllegalStateException("no layout installed at " + store.layoutsPath());
        }
        return layout;
    }

    /**
     * Adds a mirror set, the counterpart of SkyLog's {@code dup}.
     *
     * <p>The new set starts <b>empty</b>, at the position the log had reached when the seal
     * landed, and serves nothing below it. That matches SkyLog's dup semantics and means no bulk
     * backfill: a reader on the new cloud starts from the join point, and anything earlier has to
     * be read from a set that holds it.
     */
    public ReconfigReport dup(ReplicaSet newMirror) throws Exception {
        // Checked before sealing. Sealing stalls every client in the deployment, so discovering a
        // bad request afterwards would mean an outage for nothing.
        if (current().byName(newMirror.name()) != null) {
            throw new IllegalStateException(
                    "set " + newMirror.name() + " is already in the layout");
        }
        return reconfigure("dup", (layout, tail) -> {
            if (layout.byName(newMirror.name()) != null) {
                throw new IllegalStateException(   // backstop: the layout may have moved under us
                        "set " + newMirror.name() + " is already in the layout");
            }
            List<ReplicaSet> sets = new ArrayList<>(layout.sets());
            sets.add(newMirror
                    .withRole(ReplicaSet.Role.MIRROR)
                    .withStartPosition(tail));
            return sets;
        });
    }

    /**
     * Swaps the home and mirror roles, the counterpart of SkyLog's {@code move}.
     *
     * <p>No data moves: the mirror already holds the whole log, because every append went through
     * it. What changes is which cloud accepts appends first and which sequencer is active -- and
     * because the sequencer endpoint lives on the replica set, swapping the roles relocates it
     * with no extra input.
     *
     * <p>This is the expensive reconfiguration, since appends stall for the entire window, and it
     * is the headline number for the experiment.
     */
    public ReconfigReport move() throws Exception {
        if (current().mirror() == null) {
            throw new IllegalStateException("cannot move: no mirror set to move to");
        }
        return reconfigure("move", (layout, tail) -> {
            ReplicaSet home = layout.home();
            ReplicaSet mirror = layout.mirror();
            if (mirror == null) {
                throw new IllegalStateException("cannot move: no mirror set to move to");
            }
            List<ReplicaSet> sets = new ArrayList<>();
            // The old mirror becomes head of the chain; the old home becomes the tail.
            sets.add(mirror.withRole(ReplicaSet.Role.HOME));
            sets.add(home.withRole(ReplicaSet.Role.MIRROR));
            for (ReplicaSet other : layout.sets()) {
                if (!other.name().equals(home.name()) && !other.name().equals(mirror.name())) {
                    sets.add(other);
                }
            }
            return sets;
        });
    }

    /**
     * Relocates the mirror to a different cloud, keeping home where it is.
     *
     * <p>Distinct from {@link #move()}, which swaps the roles of two sets that both already hold
     * the log. Here the chain keeps its shape -- home stays home -- and the second link is served
     * by a different cloud from the seal point onwards.
     *
     * <p>The incoming set starts <b>empty</b>, exactly as a {@code dup} does, so nothing is copied
     * and the reconfiguration costs one seal rather than a data migration. Positions below the
     * join point live only on home from then on, which is fine because home holds the whole log;
     * a reader on the new mirror must start at its {@code start_position}.
     *
     * <p>The outgoing set is dropped from the layout. It keeps whatever it had on disk, but stops
     * being part of the chain, so nothing routes to it and its epoch never advances again.
     *
     * <p><b>Cheaper than {@link #move()} by construction: the sequencer does not move.</b> It lives
     * on the home set, home is untouched here, so the same process stays active across the
     * reconfiguration -- there is no promotion of a standby and no window where the layout could
     * name a home cloud and a sequencer in different places. Activation is still required, to bump
     * the epoch and rewind the counter to the recovered tail so that positions handed out before
     * the seal but never written are reclaimed rather than left as holes; it is simply a call to
     * the same endpoint as before. The saving shows up as a smaller {@code activateMs}.
     */
    public ReconfigReport moveMirror(ReplicaSet newMirror) throws Exception {
        Layout before = current();
        ReplicaSet outgoing = before.mirror();
        if (outgoing == null) {
            throw new IllegalStateException("cannot move the mirror: there is no mirror set");
        }
        if (outgoing.name().equals(newMirror.name())) {
            throw new IllegalStateException(
                    "the mirror is already " + newMirror.name());
        }
        if (before.home().name().equals(newMirror.name())) {
            throw new IllegalStateException(
                    newMirror.name() + " is the home set; use move to swap roles instead");
        }
        return reconfigure("move-mirror", (layout, tail) -> {
            List<ReplicaSet> sets = new ArrayList<>();
            sets.add(layout.home());
            sets.add(newMirror.withRole(ReplicaSet.Role.MIRROR).withStartPosition(tail));
            Layout next = new Layout(layout.epoch() + 1, sets);
            // Guard rather than comment: if this ever stops holding, the operation has quietly
            // become a sequencer relocation and the reasoning above no longer applies.
            if (!next.sequencerEndpoint().equals(layout.sequencerEndpoint())) {
                throw new IllegalStateException(
                        "moving the mirror must not move the sequencer: "
                                + layout.sequencerEndpoint() + " -> " + next.sequencerEndpoint());
            }
            return sets;
        });
    }

    /** Builds the next epoch's sets, given the current layout and the recovered tail. */
    @FunctionalInterface
    public interface Transform {
        List<ReplicaSet> apply(Layout current, long recoveredTail);
    }

    /**
     * The reconfiguration protocol, in order. Every step is a separate WAN round trip from the
     * admin node, which is why {@link ReconfigReport} times them individually.
     */
    public synchronized ReconfigReport reconfigure(String op, Transform transform) throws Exception {
        Layout current = current();
        long newEpoch = current.epoch() + 1;
        ReconfigReport report = new ReconfigReport(op, current.epoch(), newEpoch);
        report.startedAt = System.currentTimeMillis();

        // 1. Seal, as a command in each set's log. From here no replica accepts a write below
        //    newEpoch, and the mark each set returns is final -- Raft applied everything ordered
        //    before the seal, and the barrier stops anything old being ordered after it.
        long maxWritten = sealEverything(current, newEpoch);
        report.sealedAt = System.currentTimeMillis();

        // No settle step: the seal is ordered in each set's log, so the mark it returned already
        // accounts for everything that was in flight when it landed.
        long recoveredTail = maxWritten + 1;
        report.recoveredTail = recoveredTail;

        // 2. Build the new layout, then activate its sequencer at the recovered tail. Positions
        //    handed out before the seal but never written stay as holes, which readers fill.
        Layout next = current.next(transform.apply(current, recoveredTail));
        activateSequencer(next, newEpoch, recoveredTail);
        report.activatedAt = System.currentTimeMillis();

        // 3. Publish. Clients are still being rejected until this lands; the create() is what
        //    releases them.
        store.install(next);
        report.installedAt = System.currentTimeMillis();

        LOGGER.info("{}", report);
        return report;
    }

    /**
     * Seals every replica set, one Raft command per set.
     *
     * <p>Each set answers as a unit, the way one of Corfu's storage units does: the seal is
     * ordered in the log against the appends, so by the time it applies, everything before it has
     * applied and the mark it returns is final. There is nothing to wait for afterwards, and no
     * reason for the admin to know a set is made of three machines.
     *
     * <p>Sets are sealed in parallel because they are in different clouds and each is a WAN round
     * trip from here.
     *
     * <p>A set that cannot be sealed fails the whole reconfiguration, deliberately. Being
     * unreachable from the admin does not mean being unreachable from clients, so proceeding could
     * install a new epoch while a set still serving the old one carries on accepting writes.
     *
     * @return the highest position any set reports holding
     */
    private long sealEverything(Layout layout, long newEpoch) throws Exception {
        List<ReplicaSet> sets = layout.sets();
        List<CompletableFuture<SealResult>> replies = new ArrayList<>(sets.size());
        List<SetClient> clients = new ArrayList<>(sets.size());
        try {
            for (ReplicaSet set : sets) {
                SetClient client = SetClients.newClient(streamId, shardId, set, layout);
                clients.add(client);
                replies.add(client.seal(newEpoch));
            }
            long maxWritten = -1;
            for (int i = 0; i < sets.size(); i++) {
                SealResult result = replies.get(i).get(SEAL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                LOGGER.info("sealed set {} at epoch {}: maxWritten={} contiguous={}",
                        sets.get(i).name(), newEpoch,
                        result.getMaxWritten(), result.getMaxContiguous());
                maxWritten = Math.max(maxWritten, result.getMaxWritten());
            }
            return maxWritten;
        } finally {
            for (SetClient client : clients) {
                try {
                    client.close();
                } catch (Exception e) {
                    LOGGER.debug("seal client close failed", e);
                }
            }
        }
    }

    private void activateSequencer(Layout next, long newEpoch, long tail) {
        String endpoint = next.sequencerEndpoint();
        String[] hostPort = endpoint.split(":");
        ManagedChannel channel = ManagedChannelBuilder
                .forAddress(hostPort[0], Integer.parseInt(hostPort[1]))
                .usePlaintext()
                .build();
        try {
            SequencerGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(10, TimeUnit.SECONDS)
                    .activate(ActivateRequest.newBuilder()
                            .setId(streamKey)
                            .setNewEpoch(newEpoch)
                            .setTail(tail)
                            .build());
            LOGGER.info("activated sequencer {} at epoch {} tail {}", endpoint, newEpoch, tail);
        } finally {
            channel.shutdownNow();
        }
    }

    private static List<PeerAddress> allPeers(Layout layout) {
        List<PeerAddress> peers = new ArrayList<>();
        for (ReplicaSet set : layout.sets()) {
            peers.addAll(set.peers());
        }
        return peers;
    }

    /** Short-lived channel: the admin runs once per reconfiguration, not on a hot path. */
    private static final class Channel implements AutoCloseable {
        private final ManagedChannel channel;

        Channel(PeerAddress peer) {
            this.channel = ManagedChannelBuilder.forAddress(peer.host(), peer.grpcPort())
                    .usePlaintext()
                    .build();
        }

        StorageUnitGrpc.StorageUnitBlockingStub storage() {
            return StorageUnitGrpc.newBlockingStub(channel)
                    .withDeadlineAfter(10, TimeUnit.SECONDS);
        }

        @Override
        public void close() {
            channel.shutdownNow();
        }
    }

    @Override
    public void close() {
        if (ownsStore) {
            store.close();
        }
    }
}
