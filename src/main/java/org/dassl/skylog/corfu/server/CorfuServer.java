package org.dassl.skylog.corfu.server;

import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.HelpFormatter;
import org.apache.commons.cli.Options;
import org.apache.ratis.conf.RaftProperties;
import org.apache.ratis.grpc.GrpcConfigKeys;
import org.apache.ratis.protocol.RaftGroup;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.RaftPeer;
import org.apache.ratis.protocol.RaftPeerId;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.RaftServerConfigKeys;
import org.apache.ratis.util.SizeInBytes;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.store.ObjectStore;
import org.dassl.skylog.corfu.store.ObjectStores;
import org.dassl.skylog.corfu.layout.LayoutStore;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * One Corfu storage node: a Ratis peer, the gRPC service beside it, and -- on the chain tail --
 * the commit-mark publisher that lets upstream replicas answer reads.
 *
 * <p>Takes the whole {@link Layout} rather than just its own set, because a tail replica has to
 * know who is upstream of it, and because deriving its role and epoch from one installed layout
 * means a restarted node cannot come back with a stale view of the chain.
 *
 * <p>Constructible in-process, which is how the tests run a two-set six-peer cluster in one JVM.
 */
public class CorfuServer implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorfuServer.class);

    /**
     * This set's storage. Held as the interface rather than the Raft implementation so the
     * server, its gRPC service and its mark publisher are written against the engine contract
     * and not against Ratis.
     */
    private final StorageEngine stateMachine;
    private final RaftServer raftServer;

    /**
     * A follower's replication loop, on the primary-backup engine only. Null on the leader and on
     * every other engine. Started with the server, because it must not fetch before this peer can
     * serve; closed with it.
     */
    private ReplicaFetcher replicaFetcher;
    private final Server grpcServer;
    private final PeerAddress self;
    private final String streamId;
    private final int shardId;
    private final String setName;

    /** Rebuilt whenever a reconfiguration changes which set is the chain tail. */
    private volatile MarkPublisher markPublisher;
    private volatile long knownEpoch;

    /** Set to watch the layout for reconfigurations; null means a fixed layout. */
    private LayoutStore watchStore;
    private Thread watcher;
    private volatile boolean started;
    private volatile boolean running = true;

    /** Builds from an installed layout: the set must already be in it. */
    public CorfuServer(String streamId, int shardId, Layout layout, String setName,
                       String selfId, File dataDir) throws Exception {
        this(streamId, shardId, requireSet(layout, setName), selfId, dataDir,
                layout.epoch(), layout.chainTail().name().equals(setName));
        // Built from a layout, so the chain is already known: install the publisher now rather
        // than waiting for a watcher, which this path may not have.
        installMarkPublisher(layout);
    }

    /**
     * Builds a <b>standby</b>: forms the Raft group and elects a leader immediately, before any
     * layout admits the set.
     *
     * <p>This is what keeps Raft out of the reconfiguration window. Waiting for admission before
     * starting the server meant group formation and leader election happened <i>after</i> the new
     * layout was installed, so a client stayed blocked ~1.4s past the point the admin considered
     * the reconfiguration finished. A Corfu storage unit is simply up and idle until the
     * projection points at it; a standby Raft group is the closest equivalent.
     */
    public CorfuServer(String streamId, int shardId, ReplicaSet set, String selfId, File dataDir,
                       long epoch, boolean chainTail) throws Exception {
        this(streamId, shardId, set, selfId, dataDir, epoch, chainTail, Layout.Engine.RAFT, null);
    }

    /**
     * As above, for a chosen storage engine.
     *
     * <p>Under {@link Layout.Engine#OBJECT} there is no Raft group to form -- the set is this one
     * server and its bucket -- so no {@code RaftServer} is built, {@code dataDir} is unused, and
     * the write service is registered on the gRPC server because appends now arrive there rather
     * than through Ratis.
     */
    public CorfuServer(String streamId, int shardId, ReplicaSet set, String selfId, File dataDir,
                       long epoch, boolean chainTail, Layout.Engine engine,
                       ObjectStore objectStore) throws Exception {
        this.streamId = streamId;
        this.shardId = shardId;
        this.setName = set.name();
        // -1 so the first layout seen is always applied, including the one that admits this set.
        this.knownEpoch = -1;
        this.self = set.peer(selfId);
        if (self == null) {
            throw new IllegalArgumentException(
                    "peer " + selfId + " is not a member of set " + setName);
        }
        if (engine == Layout.Engine.OBJECT) {
            if (objectStore == null) {
                throw new IllegalArgumentException(
                        "the object engine needs a store; none was given for set " + setName);
            }
            ObjectStorageEngine objectEngine = new ObjectStorageEngine(streamId, shardId,
                    set.name(), objectStore,
                    org.dassl.skylog.corfu.store.BatchIndexes.create(streamId, shardId),
                    set.startPosition(), chainTail, epoch);
            this.stateMachine = objectEngine;
            this.raftServer = null;
            this.grpcServer = ServerBuilder.forPort(self.grpcPort())
                    .addService(new StorageService(objectEngine))
                    .addService(new AppendService(objectEngine))
                    .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                    .build();
            return;
        }

        if (engine == Layout.Engine.PRIMARY_BACKUP) {
            // The first peer is the primary, by the same convention GrpcSetClient uses to pick the
            // server it writes to. Both have to agree or clients would write to a replica that
            // does not fan out, so the convention is stated in one place and read in both.
            boolean isPrimary = set.peers().get(0).id().equals(self.id());
            // The follower set the leader waits for -- Kafka's ISR, fixed rather than shrinking.
            List<String> followerIds = new ArrayList<>();
            for (PeerAddress peer : set.peers()) {
                if (!peer.id().equals(self.id())) {
                    followerIds.add(peer.id());
                }
            }
            PrimaryBackupEngine pbEngine = new PrimaryBackupEngine(set.name(), dataDir, isPrimary,
                    isPrimary ? followerIds : List.of(), set.startPosition(), chainTail, epoch);
            if (!isPrimary) {
                // A follower pulls from the leader. Constructed here, started in start(): the
                // fetch loop must not run before this server's own gRPC port is listening, or a
                // leader fetching state back would find nothing.
                this.replicaFetcher = new ReplicaFetcher(streamId, shardId, self.id(),
                        set.peers().get(0), pbEngine);
            }
            this.stateMachine = pbEngine;
            this.raftServer = null;
            ServerBuilder<?> builder = ServerBuilder.forPort(self.grpcPort())
                    .addService(new StorageService(pbEngine))
                    // Registered on every peer, primary included: which peer is primary is a
                    // layout decision, and a server that refused to listen would have to be
                    // restarted to take the role after a move.
                    .addService(new ReplicaService(pbEngine))
                    .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes());
            if (isPrimary) {
                // Only the primary accepts client writes. A backup that served them would be a
                // second serialization point for write-once, which is the one thing this engine
                // cannot have.
                builder.addService(new AppendService(pbEngine));
            }
            this.grpcServer = builder.build();
            LOGGER.info("set {} peer {} starting as {}", setName, self.id(),
                    isPrimary ? "leader with " + followerIds.size() + " followers"
                              : "follower fetching from " + set.peers().get(0).id());
            return;
        }

        // Held concretely for the builder below, which needs the Ratis type; the field it is
        // assigned to is the engine interface.
        CorfuStateMachine raftEngine = new CorfuStateMachine(streamId, shardId, set.name(),
                set.startPosition(), chainTail, epoch);
        this.stateMachine = raftEngine;

        RaftProperties props = new RaftProperties();
        RaftServerConfigKeys.setStorageDir(props, List.of(dataDir));
        GrpcConfigKeys.Server.setPort(props, self.raftPort());
        GrpcConfigKeys.setMessageSizeMax(props,
                SizeInBytes.valueOf(CorfuConfig.grpcMaxMessageBytes()));
        // Sized for the bandwidth-delay product of the cross-cloud hop; see CorfuConfig.
        GrpcConfigKeys.setFlowControlWindow(props,
                SizeInBytes.valueOf(CorfuConfig.grpcFlowControlWindowBytes()));

        // The Raft log holds the only copy of the data, so nothing may be allowed to reclaim it.
        // Disabling snapshots is what keeps purge from ever running; see CorfuStateMachine.
        RaftServerConfigKeys.Snapshot.setAutoTriggerEnabled(props, false);
        RaftServerConfigKeys.Log.setPurgeUptoSnapshotIndex(props, false);
        // Match Kafka's effective durability, which is what SkyLog runs on: acknowledge once the
        // entry is in the replicas' page cache rather than fsynced. Ratis flushes before acking by
        // default, so without this Corfu pays for a durability level its comparator does not, on
        // exactly the path being measured. -Dcorfu.fsync=always restores the flush.
        RaftServerConfigKeys.Log.setUnsafeFlushEnabled(props, !CorfuConfig.fsyncOnAppend());
        RaftServerConfigKeys.Log.setSegmentSizeMax(props,
                SizeInBytes.valueOf(CorfuConfig.logSegmentSize()));
        RaftServerConfigKeys.Log.setPreallocatedSize(props,
                SizeInBytes.valueOf(CorfuConfig.logPreallocatedSize()));
        // Coalesce entries into larger sequential writes, the way the Kafka baseline's batching
        // does on the same disks; see CorfuConfig#logWriteBufferSize.
        RaftServerConfigKeys.Log.setWriteBufferSize(props,
                SizeInBytes.valueOf(CorfuConfig.logWriteBufferSize()));
        RaftServerConfigKeys.Log.Appender.setBufferByteLimit(props,
                SizeInBytes.valueOf(CorfuConfig.logAppenderBufferSize()));
        RaftServerConfigKeys.Log.setQueueElementLimit(props, CorfuConfig.writeElementLimit());
        RaftServerConfigKeys.Log.setQueueByteLimit(props,
                SizeInBytes.valueOf(CorfuConfig.writeByteLimit()));
        RaftServerConfigKeys.Write.setElementLimit(props, CorfuConfig.writeElementLimit());
        RaftServerConfigKeys.Write.setByteLimit(props,
                SizeInBytes.valueOf(CorfuConfig.writeByteLimit()));

        List<RaftPeer> peers = set.peers().stream()
                .map(p -> RaftPeer.newBuilder().setId(p.id()).setAddress(p.raftEndpoint()).build())
                .collect(Collectors.toList());
        RaftGroup group = RaftGroup.valueOf(
                RaftGroupId.valueOf(set.raftGroupUuid(streamId, shardId)), peers);

        this.raftServer = RaftServer.newBuilder()
                .setServerId(RaftPeerId.valueOf(self.id()))
                .setGroup(group)
                .setProperties(props)
                .setStateMachine(raftEngine)
                .build();

        this.grpcServer = ServerBuilder.forPort(self.grpcPort())
                .addService(new StorageService(stateMachine))
                .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                .build();

        // Left null: the upstream list comes from the layout, and applyLayout installs the
        // publisher on the first layout this server sees, admission included.
        this.markPublisher = null;
    }

    /**
     * Watches for reconfigurations.
     *
     * <p>Necessary because a move changes which set is the chain tail, and a replica that kept
     * its original belief would keep answering reads from its own contiguous prefix after ceding
     * that authority -- or, having become the tail, would keep waiting for marks nobody sends.
     * Polling rather than a watch keeps this on the same lazy-discovery model the clients use.
     */
    public synchronized CorfuServer watchLayout(LayoutStore store) {
        this.watchStore = store;
        // Attachable after start(), so boot does not have to wait for the configuration store to
        // be reachable before the Raft group can form.
        if (started && watcher == null) {
            startWatcher();
        }
        return this;
    }

    private void startWatcher() {
        watcher = new Thread(this::watchLoop, "corfu-layout-watch-" + self.id());
        watcher.setDaemon(true);
        watcher.start();
    }

    public CorfuServer start() throws Exception {
        if (raftServer != null) {
            raftServer.start();
        }
        grpcServer.start();
        if (replicaFetcher != null) {
            // After grpcServer.start(): this peer must be able to serve before it starts pulling.
            replicaFetcher.start();
        }
        if (markPublisher != null) {
            markPublisher.start();
        }
        started = true;
        if (watchStore != null && watcher == null) {
            startWatcher();
        }
        LOGGER.info("Corfu server {} up: raft={} grpc={} chainTail={}",
                self.id(), self.raftEndpoint(), self.grpcEndpoint(), stateMachine.isChainTail());
        return this;
    }

    public StorageEngine stateMachine() {
        return stateMachine;
    }

    public PeerAddress address() {
        return self;
    }

    private void watchLoop() {
        while (running) {
            try {
                Thread.sleep(200);
                Layout latest = watchStore.readCurrent();
                if (latest == null || latest.epoch() <= knownEpoch) {
                    continue;
                }
                applyLayout(latest);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOGGER.debug("layout watch failed on {}", self.id(), e);
            }
        }
    }

    private synchronized void applyLayout(Layout latest) {
        ReplicaSet set = latest.byName(setName);
        if (set == null) {
            // Either not admitted yet, or dropped by a move-mirror. Either way it stays a standby:
            // group formed, leader elected, nothing routed to it.
            LOGGER.info("set {} is not in the layout at epoch {}; standing by",
                    setName, latest.epoch());
            knownEpoch = latest.epoch();
            return;
        }
        // Admission carries the start position, which a standby could not have known at boot.
        stateMachine.admit(set.startPosition(), latest.epoch());
        boolean nowTail = latest.chainTail().name().equals(setName);
        LOGGER.info("{} applying layout epoch {} (role={} chainTail={})",
                self.id(), latest.epoch(), set.role(), nowTail);
        stateMachine.setChainTail(nowTail);

        installMarkPublisher(latest);
        if (markPublisher != null) {
            markPublisher.start();
        }
        knownEpoch = latest.epoch();
    }

    @Override
    public void close() {
        running = false;
        if (watcher != null) {
            watcher.interrupt();
        }
        if (markPublisher != null) {
            markPublisher.close();
        }
        try {
            grpcServer.shutdownNow();
        } catch (Exception e) {
            LOGGER.warn("grpc shutdown failed on {}", self.id(), e);
        }
        if (raftServer != null) {
            try {
                raftServer.close();
            } catch (Exception e) {
                LOGGER.warn("raft shutdown failed on {}", self.id(), e);
            }
        }
        try {
            stateMachine.close();
        } catch (Exception e) {
            LOGGER.warn("engine shutdown failed on {}", self.id(), e);
        }
        if (replicaFetcher != null) {
            replicaFetcher.close();
        }
    }

    /** Points the commit-mark publisher at everything upstream, or removes it if not the tail. */
    private synchronized void installMarkPublisher(Layout layout) {
        List<PeerAddress> upstream = new ArrayList<>();
        if (layout.chainTail().name().equals(setName) && layout.byName(setName) != null) {
            for (ReplicaSet other : layout.sets()) {
                if (!other.name().equals(setName)) {
                    upstream.addAll(other.peers());
                }
            }
        }
        MarkPublisher previous = markPublisher;
        markPublisher = upstream.isEmpty() ? null
                : new MarkPublisher(stateMachine, streamId, shardId, upstream);
        if (previous != null) {
            previous.close();
        }
    }

    /**
     * Node-local configuration: a properties file, with command-line flags taking precedence.
     *
     * <p>Deliberately not the layout. Reading membership from the configuration store meant the
     * Raft group could not be built until the store named this set, which put group formation and
     * leader election inside the reconfiguration window.
     */
    private static final class Config {
        private final java.util.Properties props = new java.util.Properties();
        private final CommandLine cmd;

        private Config(CommandLine cmd) {
            this.cmd = cmd;
        }

        static Config load(CommandLine cmd) throws IOException {
            Config c = new Config(cmd);
            String path = cmd.getOptionValue("config");
            if (path != null) {
                try (java.io.InputStream in = new java.io.FileInputStream(path)) {
                    c.props.load(in);
                }
                LOGGER.info("loaded node configuration from {}", path);
            }
            return c;
        }

        /** Flag wins over file, so a one-off run can override without editing anything. */
        String get(String name, String dflt) {
            String v = cmd.getOptionValue(name);
            if (v == null || v.isBlank()) {
                v = props.getProperty("corfu." + name);
            }
            return v == null || v.isBlank() ? dflt : v.trim();
        }

        String require(String name) {
            String v = get(name, null);
            if (v == null) {
                throw new IllegalArgumentException(
                        "missing required setting: --" + name + " or corfu." + name
                                + " in the --config file");
            }
            return v;
        }
    }

    private static ReplicaSet requireSet(Layout layout, String setName) {
        ReplicaSet set = layout.byName(setName);
        if (set == null) {
            throw new IllegalArgumentException("set " + setName + " is not in " + layout);
        }
        return set;
    }

    public static void main(String[] args) throws Exception {
        Options options = new Options();
        options.addOption("s", "stream", true, "Stream id (required)");
        options.addOption("p", "shard", true, "Shard id (default: 0)");
        options.addOption(null, "set", true, "Replica set name, e.g. cloud1 (required)");
        options.addOption(null, "id", true, "This peer's id, e.g. cloud1-0 (required)");
        options.addOption("d", "data-dir", true,
                "Storage directory (required for the raft and primary_backup engines)");
        options.addOption("z", "zookeeper", true,
                "ZooKeeper connect string holding the installed layout (required)");
        options.addOption(null, "peers", true,
                "Comma-separated id@host:raftPort:grpcPort for every peer in this set (required). "
                        + "Taken from the command line rather than the layout so the Raft group "
                        + "forms and elects a leader before the set is admitted to the chain.");
        options.addOption(null, "sequencer", true, "This cloud's sequencer, host:port (optional)");
        options.addOption(null, "engine", true,
                "Storage engine: raft (default), object, or primary_backup");
        options.addOption(null, "store-type", true,
                "Object engine: s3, azure, or memory");
        options.addOption(null, "store-bucket", true,
                "Object engine: bucket (s3) or container (azure)");
        options.addOption(null, "store-region", true, "Object engine: region, for s3");
        options.addOption(null, "store-endpoint", true,
                "Object engine: account URL for azure, or an S3-compatible endpoint");
        options.addOption("c", "config", true,
                "Properties file holding this node's static configuration, written by "
                        + "scripts/start_corfu.sh. Mirrors how a Kafka broker reads "
                        + "server-<node>.properties. Explicit flags override it.");
        options.addOption("h", "help", false, "Print this help message");

        CommandLine cmd = new DefaultParser().parse(options, args);
        // Static, node-local facts come from a file, the way a Kafka broker takes broker.id,
        // log.dirs and listeners from server.properties. What stays in ZooKeeper is the
        // projection -- role, start position, which set is the chain tail -- because that is
        // global by nature: a storage unit cannot decide on its own that a move-mirror just made
        // it the tail. Kafka splits the same way, with topic and ISR state in ZooKeeper.
        // The consequence that matters here: nothing on the boot path reads ZooKeeper, so the
        // Raft group forms and elects from local input alone.
        final Config conf = Config.load(cmd);
        if (cmd.hasOption("help")) {
            new HelpFormatter().printHelp("CorfuServer", options);
            return;
        }

        String streamId = conf.require("stream");
        int shardId = Integer.parseInt(conf.get("shard", "0"));
        String setName = conf.require("set");

        // The peer list comes from the command line, not the layout, which is the whole point:
        // the group can form and elect a leader before any layout mentions this set. Admission
        // then only has to supply the role and the start position.
        List<PeerAddress> peers = new ArrayList<>();
        for (String spec : conf.require("peers").split(",")) {
            peers.add(PeerAddress.parse(spec.trim()));
        }
        // Provisional. Both are corrected by applyLayout the moment a layout names this set;
        // re-basing is safe because a standby cannot have been written to.
        ReplicaSet set = new ReplicaSet(setName, ReplicaSet.Role.MIRROR, 0,
                conf.get("sequencer", "unset:0"), peers);

        // The engine is node-local and static, like the data directory: a server has to know how
        // it stores bytes before any layout reaches it. The layout carries the engine too, for
        // clients to read, and the two are expected to agree -- a server told "object" while the
        // layout says "raft" would form a group nobody writes to.
        Layout.Engine engine = Layout.Engine.valueOf(
                conf.get("engine", "raft").trim().toUpperCase());

        final CorfuServer server;
        if (engine == Layout.Engine.OBJECT) {
            // Store properties are read from the same file, so a script can generate the whole
            // configuration; credentials are not among them -- both SDKs take identity from the
            // ambient chain.
            // The CLI spells these with dashes and the properties file with dots, matching how
            // every other option in this class is spelled in each place.
            for (String key : new String[]{"store.type", "store.bucket", "store.region",
                    "store.endpoint",
                    "index.jdbc.url", "index.jdbc.user", "index.jdbc.password"}) {
                String value = conf.get(key.replace('.', '-'), conf.get(key, null));
                if (value != null) {
                    System.setProperty("corfu." + key, value);
                }
            }
            ObjectStore objectStore = ObjectStores.create(CorfuConfig.storeType());
            LOGGER.info("set {} storing in {} ({})", setName, CorfuConfig.storeType(),
                    CorfuConfig.storeBucket());
            server = new CorfuServer(streamId, shardId, set, conf.require("id"), null, 0, false,
                    Layout.Engine.OBJECT, objectStore);
        } else {
            // Both remaining engines keep their bytes on local disk, so both need the data
            // directory. The engine is passed explicitly rather than through the 7-argument
            // constructor, which hardcodes RAFT -- routing PRIMARY_BACKUP through that would
            // silently start a Raft group instead.
            server = new CorfuServer(streamId, shardId, set, conf.require("id"),
                    new File(conf.require("data-dir")), 0, false, engine, null);
        }
        Runtime.getRuntime().addShutdownHook(new Thread(server::close));

        // Raft first, from local configuration alone. Connecting to the layout store blocks until
        // ZooKeeper answers, so doing it first would put the configuration store back on the boot
        // path and leave the group unformed until it responded.
        server.start();

        LayoutStore store = new LayoutStore(conf.require("zookeeper"), streamId, shardId);
        Runtime.getRuntime().addShutdownHook(new Thread(store::close));
        server.watchLayout(store);
        LOGGER.info("CorfuServer {} standing by in set {} with peers {}",
                conf.require("id"), setName, peers);
        Thread.currentThread().join();
    }
}
