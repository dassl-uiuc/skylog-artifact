package org.dassl.skylog.corfu;

/**
 * Every Corfu tunable, in one place.
 *
 * <p>These are system properties rather than CLI options on purpose: the benchmark harness
 * selects Corfu through the existing {@code --mode corfu} argument, so adding CLI options
 * would mean threading new arguments through {@code run_sync_producer} and
 * {@code start_skylog_consumer} in {@code scripts/common.sh}. Injecting
 * {@code $CORFU_JAVA_OPTS} before the main class is a one-token change per launch function
 * and keeps the CLI surface at zero new options.
 */
public final class CorfuConfig {

    private CorfuConfig() {}

    /** How a reader bounds what it is allowed to return. See {@code corfu.read.consistency}. */
    public enum ReadConsistency {
        /**
         * Bounded by the commit mark pushed from the chain tail (the mirror set). Costs one WAN
         * one-way in visibility, not in latency. Default.
         */
        COMMITTED,
        /**
         * Always read the chain tail, crossing the WAN from the home cloud. Paper-exact, and the
         * number that shows Corfu cannot serve local reads in both clouds.
         */
        TAIL,
        /** Local contiguous prefix, ignoring global commit state. Upper-bound ablation only. */
        LOCAL
    }

    // ---- client ----
    //
    // There is deliberately no append-retry knob. A retry cannot be transparent at this layer,
    // because it re-acquires a position and so writes the payload somewhere else; see
    // CorfuAppender#attempt. Ratis retries underneath, idempotently, and that is left alone.

    /**
     * When false, the client contends for positions instead of asking a sequencer: probe the
     * tail, try, and on ERR_OVERWRITTEN advance and retry. Corfu remains correct without a
     * sequencer because storage is write-once; this makes the sequencer's value measurable.
     */
    public static boolean sequencerEnabled() {
        return boolProp("corfu.sequencer.enabled", true);
    }

    /**
     * How long a client waits for one Raft request before calling it failed. Ratis defaults to 3 s.
     *
     * <p>Raised, because at 3 s this was not a timeout so much as a demolition charge. A stall in
     * the log path pushes a request past 3 s; the request fails; the retry policy eventually
     * exhausts; and Ratis responds by <b>closing the client permanently</b>, so every later append
     * on that thread gets AlreadyClosedException until {@link
     * org.dassl.skylog.corfu.client.CorfuAppender} notices and rebuilds it. A clean 40 s run on
     * spinning-disk-backed storage produced 114 such closures and 30 timeouts; the same run with
     * the log in tmpfs produced none of either.
     *
     * <p>Because OrderedAsync is a per-client ordered window, one request that stalls holds up
     * every append queued behind it, which is how a 0.03% timeout rate cost roughly half the
     * throughput. Waiting out a stall is far cheaper than tearing the client down over it.
     */
    public static long clientRequestTimeoutMs() {
        return longProp("corfu.client.request.timeout.ms", 60_000);
    }

    /** Per-Raft-client outstanding request window; Ratis defaults this to 100. */
    public static int clientOutstandingMax() {
        return intProp("corfu.client.outstanding.max", 200);
    }

    public static ReadConsistency readConsistency() {
        String v = System.getProperty("corfu.read.consistency", "committed");
        return ReadConsistency.valueOf(v.trim().toUpperCase());
    }

    /**
     * When true, each appender times the three phases of an append separately -- the sequencer
     * round trip, the home set's Raft round, and the mirror set's -- and prints percentiles at
     * exit. Off by default; it costs two extra nanoTime calls and a histogram record per append.
     */
    public static boolean tracePhases() {
        return boolProp("corfu.trace.phases", false);
    }

    /**
     * How many replicas of a set must hold an entry before the append is acknowledged.
     *
     * <p><b>This setting is currently inert, and the knob exists to record that.</b> Ratis
     * produces the reply to {@code async().send()} from {@code applyTransaction} on the leader,
     * which runs once the entry is committed -- at a majority. The ReplicationLevel argument
     * governs {@code watch()}-style waits, not when a send's reply returns. Verified by killing a
     * home follower: with ALL requested, appends still completed at unchanged latency, which is
     * impossible if three of three were required.
     *
     * <p>That leaves a real and unclosed difference with the baseline. Kafka here runs
     * {@code acks=all} with replication factor 3, which waits for the <b>entire in-sync replica
     * set</b>; {@code min.insync.replicas=2} is only a floor that rejects the write if the ISR
     * shrinks below two, it never reduces the acknowledgement set. So Kafka acks at three of
     * three and Corfu at two of three -- a weaker durability bar on every hop.
     *
     * <p>Closing it through Ratis means send-then-watch, and that second round trip would add a
     * full WAN crossing on the mirror hop. That cost is an artifact of Ratis's client API rather
     * than of the durability semantics, so charging Corfu for it would distort the comparison in
     * the other direction. Left as a documented deviation.
     */
    public static org.apache.ratis.proto.RaftProtos.ReplicationLevel replicationLevel() {
        String v = System.getProperty("corfu.replication.level", "all");
        return "majority".equalsIgnoreCase(v)
                ? org.apache.ratis.proto.RaftProtos.ReplicationLevel.MAJORITY
                : org.apache.ratis.proto.RaftProtos.ReplicationLevel.ALL;
    }





    /** Server-side long-poll budget for a read. Mirrors Kafka's poll timeout. */
    public static int pollTimeoutMs() {
        return intProp("corfu.poll.timeout.ms", 500);
    }

    /** How long a gap must persist below the readable watermark before the reader fills it. */
    public static long holeFillTimeoutMs() {
        return longProp("corfu.hole.fill.timeout.ms", 200);
    }

    // ---- object-storage engine ----
    //
    // Only the object engine reads these; the Raft engine has its own block below.

    /**
     * How long a batch stays open waiting for company, in milliseconds.
     *
     * <p>Reads as a latency knob and is at least as much a <b>cost</b> knob. One PUT is issued per
     * interval per set no matter the offered load, so the request bill is 1/linger per set whether
     * the system is saturated or idle. Measured against real stores from in-region VMs, the spread
     * is not marginal: a 1 ms window costs about $994/day across both sets and a 250 ms window
     * about $4/day, for 86 ms and 659 ms of append latency respectively.
     *
     * <p>Defaults to Aiven Inkless's broker-side {@code produce.commit.interval.ms}. Matching the
     * comparator matters more than tuning past it: with diskless Kafka reported around 900 ms
     * end-to-end, running this system at a shorter window would flatter it by measuring a tuning
     * difference rather than the architectural one -- a client-driven chain with a sequencer
     * against broker-side batching.
     *
     * <p>Note the window is paid <b>twice</b> on this design, once at home and once at the mirror,
     * where an asynchronous Kafka producer pays it once and is not blocked on it at all. That is
     * why the same number does not mean the same thing in the two systems, and why the curve is
     * worth publishing rather than a single point.
     */
    public static long batchLingerMs() {
        return longProp("corfu.batch.linger.ms", 250);
    }

    /**
     * Closes a batch early once it reaches this size, so a burst does not build one huge object.
     *
     * <p>Inkless's {@code produce.buffer.max.bytes}. Inert at the benchmark's load -- the window
     * closes a batch at a few hundred KB, far below this -- and it exists for the burst case.
     */
    public static int batchMaxBytes() {
        return intProp("corfu.batch.max.bytes", 8 * 1024 * 1024);
    }

    public static int batchMaxRecords() {
        return intProp("corfu.batch.max.records", 2048);
    }

    /** Objects being written at once per set. Beyond this, appends wait -- deliberate backpressure. */
    public static int batchMaxInFlight() {
        return intProp("corfu.batch.max.inflight", 8);
    }

    /**
     * How long a seal waits for in-flight uploads to settle before reporting its marks.
     *
     * <p>Generous on purpose. Giving up early would report a high-water mark while a write is
     * still outstanding, and the next epoch's sequencer starts from that mark -- so the cost of
     * impatience is two values at one position, against a stall of at most this long on a path
     * that already crosses a WAN.
     */
    public static long sealDrainMs() {
        return longProp("corfu.seal.drain.ms", 30_000);
    }

    /**
     * Where batch metadata is committed before an append is acknowledged.
     *
     * <p>{@code memory} keeps it in the process, which is enough for a benchmark that starts from
     * an empty bucket but leaves a restarted server unable to serve its own history. A JDBC URL
     * makes it durable, and puts a synchronous database write on the append path -- which is what
     * Inkless pays, and therefore what a fair comparison has to pay too.
     */
    public static String batchIndexUrl() {
        return System.getProperty("corfu.index.jdbc.url", "");
    }

    public static String batchIndexUser() {
        return System.getProperty("corfu.index.jdbc.user", "corfu");
    }

    public static String batchIndexPassword() {
        return System.getProperty("corfu.index.jdbc.password", "");
    }

    /** Connections held open; one per upload that can be in flight, since each ends in an insert. */
    public static int batchIndexPoolSize() {
        return intProp("corfu.index.pool.size", 16);
    }

    /**
     * How long a client holds records before sending them as one request. Zero disables it.
     *
     * <p>Off by default, because this design does not batch client-side: the sequencer assigns a
     * position per record, so a client sends each as soon as it knows where the record belongs.
     * A diskless Kafka batches twice -- once in the producer's accumulator, once in the broker's
     * -- and the difference is roughly the gap between the two systems' single-cloud appends.
     *
     * <p>Set it to measure that difference rather than argue about it. Results taken with it on
     * describe this system configured to match a comparator's batching topology, not its own
     * behaviour, and should be labelled that way.
     */
    public static long clientBatchLingerMs() {
        return longProp("corfu.client.batch.linger.ms", 0);
    }

    public static int clientBatchMaxRecords() {
        return intProp("corfu.client.batch.max.records", 1024);
    }

    public static int clientBatchMaxBytes() {
        return intProp("corfu.client.batch.max.bytes", 1024 * 1024);
    }

    /** Which object store backs a set: {@code s3}, {@code azure}, or {@code memory}. */
    public static String storeType() {
        return System.getProperty("corfu.store.type", "memory");
    }

    /** The bucket (S3) or container (Azure) this set writes to. */
    public static String storeBucket() {
        return System.getProperty("corfu.store.bucket");
    }

    public static String storeRegion() {
        return System.getProperty("corfu.store.region");
    }

    /**
     * Overrides the service endpoint: required for Azure (the account URL), optional for S3 where
     * it points at MinIO or another S3-compatible service instead of AWS.
     */
    public static String storeEndpoint() {
        return System.getProperty("corfu.store.endpoint");
    }

    /**
     * An Azure connection string, for local use against Azurite. Left unset in the deployment,
     * where identity comes from the VM's managed identity instead and no secret is written to
     * disk.
     */
    public static String azureConnectionString() {
        return System.getProperty("corfu.store.azure.connection-string");
    }

    /**
     * HTTP connections the store client may hold open.
     *
     * <p>Has to cover the uploads in flight plus reads, or the pool becomes the bottleneck well
     * before the store does and the measurement is of this number rather than of the cloud.
     */
    public static int storeMaxConnections() {
        return intProp("corfu.store.max.connections", 200);
    }

    public static long storeTimeoutMs() {
        return longProp("corfu.store.timeout.ms", 30_000);
    }

    /**
     * Whether a read may be served from the tail cache, or must go to the object store.
     *
     * <p>Off by default, which is the fast path and the one the benchmark normally measures. Set
     * it to serve reads the way a Kafka broker does: Kafka has no application-level tail cache at
     * all -- a fetch is sendfile() from a log segment, and the page cache underneath it is an
     * operating-system detail the broker never sees. Inkless keeps that shape and swaps the file
     * for an object store, so a miss there costs a GET rather than a disk seek.
     *
     * <p>This engine, by contrast, intercepts reads before the storage layer entirely, and in the
     * steady state the object store is never touched. That is a genuine structural advantage over
     * both, and comparing against either is only like-for-like with this set -- which is why it
     * exists, rather than as a tuning knob.
     *
     * <p>The cache is still populated and still consulted for the winner of a write-once
     * collision; only the read path bypasses it.
     */
    public static boolean bypassTailCacheOnRead() {
        return boolProp("corfu.read.bypass.tail.cache", false);
    }

    /**
     * How long a client waits for one append before calling it failed.
     *
     * <p>Has to cover the batch it is waiting behind plus the PUT that stores it, with room for a
     * slow tail -- object stores have a long one. Too tight and a perfectly good append is
     * abandoned while its bytes are still being written.
     */
    public static long appendDeadlineMs() {
        return longProp("corfu.append.deadline.ms", 60_000);
    }

    /**
     * Decoded batch objects held for cold reads.
     *
     * <p>Distinct from the tail cache, and needed for a different reason: a reader scanning
     * positions that have aged out would otherwise fetch the same object once per record, since a
     * batch holds many. With this, a sequential cold scan costs one GET per object.
     */
    public static long objectCacheBytes() {
        return longProp("corfu.object.cache.bytes", 256L * 1024 * 1024);
    }

    // ---- server ----

    /**
     * Entries held in the tail cache. Tailing readers -- all of the benchmark -- are served from
     * here and never touch the Raft log. Memory is roughly this times the record size, so 16384
     * at 4 KB is ~64 MB, about 10 s of buffer at the benchmark's 1500 rec/s.
     */
    public static int tailCacheEntries() {
        return intProp("corfu.tail.cache.entries", 16384);
    }

    /**
     * Whether an append waits for the Raft log to reach disk before being acknowledged.
     *
     * <p>Defaults to {@code none}, which is the setting that makes the comparison fair rather than
     * the one that makes Corfu look good. SkyLog's storage is Kafka configured with
     * {@code acks=all} and {@code min.insync.replicas=2} and no {@code flush.messages} or
     * {@code flush.ms} override, so it acknowledges from the page cache of the in-sync replicas
     * and never fsyncs per record. Ratis flushes by default, so leaving it alone would charge
     * Corfu for a durability level its comparator is not paying, on the very path being measured.
     *
     * <p>{@code always} restores Ratis's default for a durability-vs-latency ablation.
     */
    public static boolean fsyncOnAppend() {
        return "always".equalsIgnoreCase(System.getProperty("corfu.fsync", "none"));
    }

    /**
     * Raft log segment size, and how much of a segment is preallocated at a time.
     *
     * <p>These matter far more than they look on rotational storage, which is what these nodes
     * have. Ratis preallocates by writing real zeros, so every byte of the log is written twice:
     * once as zero fill and once as data. That is cheap in bandwidth -- the drives do 113 MB/s
     * sequential against about 12 MB/s of log -- but the fill runs ahead of the write point on the
     * single log-worker thread, and on a seeking disk the two streams interleave badly.
     *
     * <p>Preallocating a whole 64 MB segment at once measured as a 0.59 s stall of every append in
     * the set. Preallocating in smaller units keeps the same total work but bounds each pause,
     * which is worth 37% of throughput here: 2734 ops/s at 64 MB against 3735 ops/s at 1 MB, on
     * otherwise identical runs. Hence the 1 MB default.
     */
    public static String logSegmentSize() {
        return System.getProperty("corfu.log.segment.bytes", "64MB");
    }

    public static String logPreallocatedSize() {
        return System.getProperty("corfu.log.preallocated.bytes", "1MB");
    }

    /**
     * How much the log worker buffers before issuing a write, and how much the leader ships to a
     * follower in one AppendEntries.
     *
     * <p>This is the knob that decides whether Corfu writes like Kafka or not. Kafka's producer
     * batches records and the broker appends a batch as one sequential write; Ratis, driven one
     * append at a time, writes each 4 KB entry on its own. Same bytes, far more syscalls and far
     * smaller I/Os, against the same spinning disks in the same {@code /data}. Buffering lets the
     * log worker coalesce entries that arrive together into one write, which is the batching the
     * comparator gets for free from its client.
     *
     * <p>Ratis requires the write buffer to be strictly larger than the appender buffer, so these
     * two move together.
     */
    public static String logWriteBufferSize() {
        return System.getProperty("corfu.log.write.buffer.bytes", "16MB");
    }

    public static String logAppenderBufferSize() {
        return System.getProperty("corfu.log.appender.buffer.bytes", "8MB");
    }

    /**
     * Server-side admission limits: pending writes, and the log worker's input queue.
     *
     * <p>Raised well above Ratis's defaults because the whole benchmark is deep pipelines of small
     * appends, and hitting either limit turns into backpressure that reads to the client as a
     * stalled request.
     */
    public static int writeElementLimit() {
        return intProp("corfu.write.element.limit", 8192);
    }

    public static String writeByteLimit() {
        return System.getProperty("corfu.write.byte.limit", "512MB");
    }

    /** Interval at which the chain tail publishes its commit mark upstream. */
    public static long markIntervalMs() {
        return longProp("corfu.mark.interval.ms", 5);
    }

    /**
     * Cap on a single ReadRange reply. Must stay well under the gRPC message limit below;
     * SkyLogConsumer asks for 1000 records, which at 4 KB is already past gRPC's 4 MB default.
     */
    /**
     * Records a fetch waits to accumulate before answering, bounded by the poll timeout.
     *
     * <p>Kafka's {@code fetch.min.bytes}, in records. Its default is 1 -- answer as soon as
     * anything is there -- and so is this, which means the default configuration of both systems
     * returns eagerly and the comparison is like-for-like without setting anything.
     *
     * <p>Raising it is an ablation: it trades latency for batch size, and it is the knob that
     * decides whether a reader issues many small fetches or few large ones. At 5000 records/s a
     * consumer that answers instantly collects only what arrived during one round trip, which
     * measured at 6.8 records per fetch.
     */
    /**
     * How long a follower's fetch parks at the leader when there is nothing new.
     *
     * <p>Long-polling is what keeps pull replication off the critical path: the fetch is already
     * waiting when the record arrives, so the record ships immediately rather than on the next
     * poll. Too short and every append pays a poll interval; too long only costs an idle RPC.
     */
    public static int replicaFetchWaitMs() {
        return intProp("corfu.replica.fetch.wait.ms", 500);
    }

    /** Records a follower will take in one fetch. */
    public static int replicaFetchMaxEntries() {
        return intProp("corfu.replica.fetch.max.entries", 1000);
    }

    public static int readMinEntries() {
        return intProp("corfu.read.min.entries", 1);
    }

    /**
     * Records a fetch will return at most.
     *
     * <p>The other end of the same ablation: pinning it to 1 makes every record cost a round trip,
     * which isolates how much of this reader's throughput comes from batching at all.
     */
    public static int readMaxEntries() {
        return intProp("corfu.read.max.entries", 1000);
    }

    public static int maxReadBytes() {
        return intProp("corfu.read.max.bytes", 8 * 1024 * 1024);
    }

    /**
     * gRPC/HTTP2 flow-control window for the Ratis transport.
     *
     * <p>Left at Ratis's 1 MB default, and the knob exists mainly to record a negative result.
     *
     * <p>1 MB over a 58 ms round trip caps a single connection at about 18 MB/s, and the measured
     * throughput ceiling of 16.3 MB/s sat suspiciously close to that. Raising it to 32 MB was
     * measured and changed nothing: 400 threads went 2605 to 2794 ops/s, 800 threads went 3697 to
     * 3502, both within noise. The coincidence was just a coincidence -- every producer thread has
     * its own connection, so each carries only tens of KB/s and none of them is anywhere near a
     * per-connection limit.
     *
     * <p>Raising it is also not free: the window is per connection, and with hundreds of client
     * connections a large value is a lot of potential buffer. Only worth increasing if the
     * deployment moves to few, fat connections.
     */
    public static int grpcFlowControlWindowBytes() {
        return intProp("corfu.grpc.flow.control.window.bytes", 1024 * 1024);
    }

    /** Raised from gRPC's 4 MB default on both channel and server. */
    public static int grpcMaxMessageBytes() {
        return intProp("corfu.grpc.max.message.bytes", 64 * 1024 * 1024);
    }

    // ---- helpers ----

    private static int intProp(String key, int dflt) {
        String v = System.getProperty(key);
        return v == null || v.isBlank() ? dflt : Integer.parseInt(v.trim());
    }

    private static long longProp(String key, long dflt) {
        String v = System.getProperty(key);
        return v == null || v.isBlank() ? dflt : Long.parseLong(v.trim());
    }

    private static boolean boolProp(String key, boolean dflt) {
        String v = System.getProperty(key);
        return v == null || v.isBlank() ? dflt : Boolean.parseBoolean(v.trim());
    }
}
