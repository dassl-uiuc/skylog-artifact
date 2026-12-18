package org.dassl.skylog.corfu.server;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.state.IndexJournal;
import org.dassl.skylog.corfu.state.PositionIndex;
import org.dassl.skylog.corfu.state.RecordLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A replica set replicated by followers fetching from a leader, as Kafka does.
 *
 * <p>The third engine, beside the Raft one and the object one, and it exists to answer a narrow
 * question: how much of this design's latency is Corfu's shape, and how much is Ratis's machinery?
 * The Raft engine's own phase trace puts about 3.2 ms of an intra-datacenter append inside Ratis --
 * protobuf decode, log append, the single-threaded state machine applying, the reply -- against
 * roughly 0.35 ms of actual network. This engine keeps the protocol identical and replaces only
 * that machinery, so the difference between the two is what Ratis costs.
 *
 * <p>An append is ordered the same way the object engine's is, and for the same reasons:
 *
 * <ol>
 *   <li><b>Fence</b> -- refuse anything below the sealed epoch or below this set's start position.
 *   <li><b>Reserve</b> -- claim the position, deciding write-once. Serialized on {@code this}.
 *   <li><b>Store</b> -- write the record to the local log.
 *   <li><b>Replicate</b> -- send to both backups in parallel and wait for both.
 *   <li><b>Publish</b> -- make the position readable.
 *   <li><b>Acknowledge</b> -- only now does the client hear that its append succeeded.
 * </ol>
 *
 * <p>Steps 2 and 5 stay separate for the reason they do everywhere else: publishing at reserve
 * time would let a seal in between report a high-water mark covering records that were never
 * replicated, and {@code CorfuAdmin} starts the next epoch's sequencer just past that mark -- so
 * the same position would be handed out twice, to two different writers.
 *
 * <p><b>No tail cache.</b> The other two engines keep one and serve tailing reads out of
 * application memory; this one reads its own log file, which is the shape a Kafka fetch has. That
 * is a deliberate difference and not an omission -- see {@link RecordLog}.
 *
 * <p><b>Durability.</b> A record is in three page caches before its client hears about it, which
 * is the same bar the Raft engine clears with unsafe-flush enabled. Followers persist through the
 * same {@link RecordLog} the leader uses, so the acknowledgement means the same thing on both
 * engines and the latency comparison is like-for-like.
 *
 * <p><b>Why pull.</b> Kafka's followers fetch; the leader never pushes. The offset a follower asks
 * from is itself the acknowledgement that it holds everything below, so no ack message exists. The
 * property that buys is isolation: the leader does not block on any follower, so one slow replica
 * falls behind instead of setting the pace for every append. The earlier push design here blocked
 * each append on {@code allOf} across both backups, which made the slowest one the pace of the
 * whole set.
 *
 * <p>What is <b>not</b> implemented is the ISR shrinking. Kafka drops a follower that has not
 * fetched within {@code replica.lag.time.max.ms} and continues on the survivors; here the follower
 * set is fixed, so a follower that stops fetching stalls appends rather than being replaced. That
 * is failure handling, which is out of scope for all three engines alike.
 */
public final class PrimaryBackupEngine implements AppendableEngine {

    /**
     * Whether reads use the one-pass windowed read ({@code RecordLog.readRun}). Off gives the
     * per-record read path the paper's Fig 10 MC-Corfu numbers were measured with; the
     * artifact's fig10/run.sh turns it off for that reason.
     */
    static final boolean READ_RUN =
            Boolean.parseBoolean(System.getProperty("corfu.read.run", "true"));

    private static final Logger LOGGER = LoggerFactory.getLogger(PrimaryBackupEngine.class);

    private final String setName;
    private final RecordLog log;

    /**
     * The durable position -> byte offset map. Written before a position is published, so nothing
     * is readable whose location is not already on disk.
     *
     * <p>Load-bearing here in a way it is not under Raft. There the Raft log can be replayed to
     * rebuild the mapping, so the journal is an optimisation; this engine has no such log, so
     * without this file a restarted replica would hold records.log and have no idea which position
     * any of its bytes belong to.
     */
    private volatile IndexJournal journal;

    /**
     * The peers that must hold a record before it is committed, by id. On the leader this is the
     * follower set; on a follower it is empty.
     *
     * <p>Kafka calls this the ISR. It is static here -- nothing shrinks it when a follower lags --
     * which is the piece a real ISR adds and which failure handling, out of scope for all three
     * engines, would need.
     */
    private final java.util.Set<String> followers;

    /**
     * Each follower's log end offset: it holds every position below this value.
     *
     * <p>Learned from the offset a follower asks to fetch from, which is the acknowledgement --
     * there is no separate ack message. A record at position P is committed once every follower's
     * LEO exceeds P.
     */
    private final ConcurrentHashMap<String, Long> followerLeo = new ConcurrentHashMap<>();

    /** Appends waiting for the follower set to catch up to their position. */
    private final ConcurrentHashMap<Long, CompletableFuture<Void>> awaitingCommit =
            new ConcurrentHashMap<>();

    /**
     * Where a stored-but-not-yet-committed record lives, so a follower can fetch it.
     *
     * <p>{@link PositionIndex} deliberately reports a reserved position as absent, because a
     * reader must not see a record before it is committed. Replication is the one path that must:
     * a follower has to receive the record in order for it to become committed at all, and reading
     * through the index would deadlock the set against itself. Entries are removed once the
     * position publishes, at which point the index answers for it.
     */
    private final ConcurrentHashMap<Long, Long> pendingOffsets = new ConcurrentHashMap<>();

    /**
     * Signalled when a record is stored locally, so a parked follower fetch can collect it.
     *
     * <p>Distinct from {@link #readable}, which fires when a record becomes <i>readable</i>. A
     * follower has to see records before they are readable -- its seeing them is what makes them
     * readable -- so the two cannot share a signal.
     */
    private final ReadableWatch stored = new ReadableWatch();

    /** Whether this server is the set's primary. Fixed at construction; there is no election. */
    private final boolean primary;

    /** Where each stored position lives in the log, and the gap-free prefix readers are bound by. */
    private volatile PositionIndex positions;

    /**
     * Replications this primary has started and not finished, so a seal can wait for them.
     *
     * <p>The object engine asks its accumulator what is outstanding; there is no accumulator here,
     * so the futures are tracked directly. Keyed by position because that is unique and lets an
     * entry remove exactly its own.
     */
    private final ConcurrentHashMap<Long, CompletableFuture<?>> inFlight = new ConcurrentHashMap<>();

    /** Wakes parked reads when a position is published or a commit mark arrives. */
    private final ReadableWatch readable = new ReadableWatch();

    private volatile long startPosition;
    private volatile long minEpoch;
    private volatile long currentEpoch;
    private volatile long commitMark;
    private volatile boolean chainTail;
    private volatile boolean admitted;

    public PrimaryBackupEngine(String setName, File dataDir, boolean primary,
                               java.util.Collection<String> followers, long startPosition,
                               boolean chainTail, long epoch) throws IOException {
        this.setName = setName;
        this.primary = primary;
        this.followers = java.util.Set.copyOf(followers);
        this.startPosition = startPosition;
        this.chainTail = chainTail;
        this.minEpoch = epoch;
        this.currentEpoch = epoch;
        this.commitMark = startPosition - 1;
        this.positions = new PositionIndex(startPosition);
        // Both take the same fsync policy, and it is the one governing the Ratis log: forcing one
        // and not the other would leave a file naming records the other does not have.
        this.log = new RecordLog(dataDir, CorfuConfig.fsyncOnAppend());
        this.journal = new IndexJournal(dataDir, CorfuConfig.fsyncOnAppend());
    }

    // ---- write path ---------------------------------------------------------------------------

    /**
     * Accepts one record from a client, answering once it is replicated or once it is refused.
     *
     * <p>Never completes exceptionally: every outcome the server has an opinion about comes back
     * as a {@link Status} in the reply, because the client has to be able to tell a sealed epoch
     * from a lost connection.
     */
    @Override
    public CompletableFuture<AppendResult> append(Entry entry) {
        final long position = entry.getPosition();

        // 1. Fence. A seal racing this is fine either way: it either shuts the append out here, or
        //    the append is already reserved and the seal's drain waits for it.
        if (entry.getEpoch() < minEpoch) {
            return refused(Status.ERR_SEALED, position);
        }
        if (position < startPosition) {
            return refused(Status.ERR_NOT_IN_SET, position);
        }

        // 2. Reserve. The write-once decision, made in exactly one place: this server. Synchronized
        //    because gRPC serves appends on a pool while PositionIndex is single-writer -- under
        //    Raft the serial apply thread provided this for free.
        synchronized (this) {
            if (!positions.reserve(position)) {
                return CompletableFuture.completedFuture(overwritten(position));
            }
            if (entry.getEpoch() > currentEpoch) {
                currentEpoch = entry.getEpoch();
            }
        }

        // 3. Store locally.
        final long offset;
        try {
            offset = log.append(entry);
        } catch (IOException e) {
            // The position stays reserved: nothing was stored, so it must not become readable, and
            // it must not be handed out again either. It reads as a gap below maxWritten, which is
            // what a reader fills.
            LOGGER.warn("append at {} failed to reach the log", position, e);
            return CompletableFuture.completedFuture(
                    result(Status.ERR_IO, position));
        }

        // 4. Publish locally so a follower fetch can see it, then wait for the followers to
        //    fetch it. The leader never pushes: it makes the record available and the followers
        //    come for it, which is why one slow follower cannot stall the others or the leader
        //    itself. What it costs is that the record ships on a follower's request rather than
        //    immediately -- hidden in practice because followers long-poll, so the request is
        //    usually already parked here when the record arrives.
        pendingOffsets.put(position, offset);
        stored.signal();

        CompletableFuture<Void> committed = awaitCommit(position);
        return committed.handle((ignored, error) -> {
            awaitingCommit.remove(position);
            if (error != null) {
                LOGGER.warn("append at {} was not replicated", position, error);
                return result(Status.ERR_IO, position);
            }
            // 5. Journal, then publish. In that order: the durable map has to name a position
            //    before a reader can be shown it, or a crash could leave a record that was served
            //    to a consumer and cannot be located again.
            try {
                recordAppend(position, offset);
            } catch (UncheckedIOException e) {
                LOGGER.warn("append at {} could not be journalled", position, e);
                return result(Status.ERR_IO, position);
            }
            synchronized (this) {
                positions.commit(position, offset);
            }
            pendingOffsets.remove(position);
            readable.signal();
            return result(Status.OK, position);
        });
    }

    /**
     * A future that completes once every follower holds {@code position}.
     *
     * <p>Kafka's {@code DelayedProduce}: the producer's request is parked until the high watermark
     * passes its offset, and what advances the watermark is followers fetching. With no followers
     * -- a single-peer set -- it is already satisfied.
     */
    private CompletableFuture<Void> awaitCommit(long position) {
        if (followers.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> waiter = new CompletableFuture<>();
        awaitingCommit.put(position, waiter);
        // Re-check after registering: a follower may have caught up between the caller storing the
        // record and this registration, and nothing would signal us again for it.
        if (committedThrough() >= position) {
            waiter.complete(null);
        }
        return waiter;
    }

    /**
     * Records a follower's log end offset, and releases whatever that makes committed.
     *
     * <p>Called from {@link ReplicaService} on every follower fetch. The offset is the
     * acknowledgement: a follower asking from 548 holds everything below it.
     */
    public void observeFollower(String peerId, long logEndOffset) {
        if (peerId == null || peerId.isEmpty()) {
            return;
        }
        followerLeo.merge(peerId, logEndOffset, Math::max);
        final long through = committedThrough();
        if (through < 0) {
            return;
        }
        // Complete every parked append the advance covers. Iterating the map is cheap because it
        // only holds appends still in flight, which is bounded by the client's concurrency.
        awaitingCommit.forEach((pos, waiter) -> {
            if (pos <= through) {
                waiter.complete(null);
            }
        });
    }

    /**
     * The highest position every follower holds -- Kafka's high watermark.
     *
     * <p>The minimum across the follower set, not a majority: a record is committed when all of
     * them have it, which is what {@code acks=all} with a full ISR means. A follower that has never
     * fetched holds nothing, so the watermark stays put until it does.
     */
    private long committedThrough() {
        long min = Long.MAX_VALUE;
        for (String peer : followers) {
            Long leo = followerLeo.get(peer);
            if (leo == null) {
                return -1;      // this follower has never been heard from
            }
            min = Math.min(min, leo);
        }
        return min == Long.MAX_VALUE ? -1 : min - 1;   // LEO is exclusive; the held position is below it
    }

    /**
     * Serves a follower's fetch: records at and above {@code from}, in position order.
     *
     * <p>Deliberately not bounded by {@link #highestReadable}. A follower must receive records
     * before they are committed, because its receiving them is what commits them -- bounding this
     * by the commit mark would deadlock the set against itself.
     */
    long readForReplication(long from, int maxEntries, int maxBytes, List<Entry> out) {
        long next = Math.max(from, startPosition);
        // maxWritten, not the readable prefix: a follower has to receive records before they are
        // committed. But maxWritten advances at *reserve* time, so the top of that range may be a
        // position whose bytes are not written yet -- entryAt returns null there and the loop
        // stops, which is why the ceiling can be optimistic without being wrong.
        final long ceiling = positions.maxWritten();
        int bytes = 0;
        while (next <= ceiling && out.size() < maxEntries && bytes < maxBytes) {
            Entry e = entryAt(next);
            if (e == null) {
                // Not committed yet. It may still be stored -- that is the normal case here, and
                // the whole reason this path exists.
                Long pending = pendingOffsets.get(next);
                e = pending == null ? null : log.read(pending);
            }
            if (e == null) {
                break;          // reserved but not yet stored: stop, the next fetch resumes here
            }
            out.add(e);
            bytes += e.getPayload().size();
            next++;
        }
        return next;
    }

    /** Where this follower's log ends, for its fetch loop to resume from. */
    long replicationCursor() {
        return positions.maxWritten() + 1;
    }

    /** Signalled when a record is stored locally, so a parked follower fetch can collect it. */
    ReadableWatch storedWatch() {
        return stored;
    }

    /**
     * Applies entries a primary has already ordered. Called on a backup, never on a primary.
     *
     * <p>The primary decided write-once, so this does not re-decide it: a position arriving twice
     * is the primary retrying, not a collision, and applying it again would be wrong only if the
     * bytes differed -- which they cannot, since the primary refuses a second writer itself.
     * Reserve-then-commit still happens in order so that a backup promoted by a {@code move}
     * exposes the same readable prefix a primary would.
     */
    public long applyReplicated(List<Entry> entries) throws IOException {
        for (Entry entry : entries) {
            long position = entry.getPosition();
            if (position < startPosition) {
                continue;
            }
            synchronized (this) {
                if (positions.contains(position)) {
                    continue;       // already have it; the primary is retrying
                }
                if (entry.getEpoch() > currentEpoch) {
                    currentEpoch = entry.getEpoch();
                }
            }
            long offset = log.append(entry);
            recordAppend(position, offset);
            synchronized (this) {
                // put(), not reserve()+commit(): there is nothing to wait for on a backup, so the
                // record is readable the moment its location is durable.
                positions.put(position, offset);
            }
            readable.signal();
        }
        return positions.contiguous();
    }

    // ---- seal ---------------------------------------------------------------------------------

    /**
     * Shuts out the old epoch and reports final marks.
     *
     * <p>Raising the barrier first is what makes the drain terminate: no further record can be
     * reserved, so the outstanding set only shrinks. Once it is empty, everything this set
     * accepted is replicated and {@code maxWritten} cannot move again -- the same guarantee the
     * Raft engine gets from having ordered the seal in the log.
     */
    @Override
    public long[] seal(long newEpoch) {
        synchronized (this) {
            if (newEpoch > minEpoch) {
                minEpoch = newEpoch;
            }
            currentEpoch = Math.max(currentEpoch, newEpoch);
        }
        try {
            IndexJournal j = journal;
            if (j != null) {
                j.recordSealAt(newEpoch);
            }
        } catch (IOException e) {
            // Raised, not swallowed: a replica that raised its barrier in memory but not on disk
            // would accept the old epoch's writes again after a restart, which is the divergence
            // the seal exists to prevent.
            throw new UncheckedIOException("cannot journal seal at epoch " + newEpoch
                    + " on " + setName, e);
        }
        drain(CorfuConfig.sealDrainMs());
        synchronized (this) {
            LOGGER.info("sealed set {} at epoch {} (maxWritten={}, contiguous={})",
                    setName, newEpoch, positions.maxWritten(), positions.contiguous());
            return new long[]{positions.maxWritten(), positions.contiguous()};
        }
    }

    /** Waits for every replication started before the barrier went up. */
    private void drain(long budgetMs) {
        // Snapshotted: the map only shrinks now that the barrier is up, and iterating it directly
        // while entries remove themselves would be a race for no benefit.
        List<CompletableFuture<?>> pending = new ArrayList<>(inFlight.values());
        if (pending.isEmpty()) {
            return;
        }
        try {
            CompletableFuture.allOf(pending.toArray(new CompletableFuture[0]))
                    .get(budgetMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("interrupted draining set {} for seal", setName);
        } catch (TimeoutException e) {
            // Reported rather than thrown: the marks are still correct, because a replication that
            // has not finished has not published and so is not counted in maxContiguous. What it
            // means is that the drain budget was too short for the link.
            LOGGER.warn("drain of set {} did not finish within {} ms; {} still in flight",
                    setName, budgetMs, pending.size());
        } catch (Exception e) {
            // An individual replication failing is already handled where it was started; here it
            // only matters that it is no longer outstanding.
            LOGGER.debug("replication failed during drain of set {}", setName, e);
        }
    }

    // ---- reads --------------------------------------------------------------------------------

    @Override
    public long highestReadable(boolean committed) {
        long local = positions.contiguous();
        if (!committed) {
            return local;
        }
        return chainTail ? local : Math.min(local, commitMark);
    }

    @Override
    public long readRange(long from, int maxEntries, int maxBytes, boolean committed,
                          List<Entry> out) {
        final long limit = highestReadable(committed);
        long next = Math.max(from, startPosition);
        if (next > limit) {
            return next;
        }

        // One windowed read for the whole batch, the way a Kafka fetch resolves to one byte range.
        //
        // The record cap is what keeps the readable bound: the run may return at most the number
        // of positions between here and the limit, so it cannot hand back one past it even though
        // the bytes are on disk. That matters on a non-tail set, whose log runs ahead of the
        // commit mark it is held to.
        // The windowed read is a fast path, not the whole story: it stops at the first record whose
        // position does not follow the last, and under concurrency that happens constantly, because
        // file order is write order. So take what it gives and continue per-record from there --
        // returning only the run would hand back a batch far shorter than asked for, which a caller
        // waiting for a minimum then has to wait out in full.
        long offset = READ_RUN ? positions.raftIndex(next) : -1;
        if (offset >= 0) {
            int room = (int) Math.min(maxEntries, limit - next + 1);
            if (log.readRun(offset, next, room, maxBytes, out) > 0 && !out.isEmpty()) {
                next = out.get(out.size() - 1).getPosition() + 1;
            }
        }

        // Continue from wherever the run stopped -- or from the start, if it returned nothing.
        int bytes = 0;
        for (Entry e : out) {
            bytes += e.getPayload().size();
        }
        while (next <= limit && out.size() < maxEntries && bytes < maxBytes) {
            Entry e = entryAt(next);
            if (e == null) {
                break;
            }
            out.add(e);
            bytes += e.getPayload().size();
            next++;
        }
        return next;
    }

    /**
     * The entry at {@code position}, read from the log file.
     *
     * <p>No cache in front, deliberately: this goes to a file with the page cache beneath it, so
     * the operating system decides whether it touches a disk -- the same path a Kafka fetch takes.
     */
    @Override
    public Entry entryAt(long position) {
        long offset = positions.raftIndex(position);
        if (offset < 0) {
            return null;            // absent, or reserved and not yet replicated
        }
        return log.read(offset);
    }

    @Override
    public boolean isHole(long position) {
        return position >= startPosition
                && !positions.isCommitted(position)
                && position < positions.maxWritten();
    }

    // ---- watermarks and chain -----------------------------------------------------------------

    @Override
    public long maxWritten() {
        return positions.maxWritten();
    }

    @Override
    public long maxContiguous() {
        return positions.contiguous();
    }

    @Override
    public long commitMark() {
        return chainTail ? positions.contiguous() : commitMark;
    }

    @Override
    public void observeCommitMark(long mark) {
        if (mark > commitMark) {
            commitMark = mark;
            // The bound a committed read is held to just moved, so anyone parked on it can go.
            readable.signal();
        }
    }

    @Override
    public ReadableWatch readableWatch() {
        return readable;
    }

    @Override
    public long minEpoch() {
        return minEpoch;
    }

    @Override
    public long currentEpoch() {
        return currentEpoch;
    }

    @Override
    public String setName() {
        return setName;
    }

    @Override
    public boolean isChainTail() {
        return chainTail;
    }

    @Override
    public void setChainTail(boolean nowChainTail) {
        if (this.chainTail != nowChainTail) {
            LOGGER.info("set {} chainTail {} -> {}", setName, this.chainTail, nowChainTail);
            if (!nowChainTail) {
                commitMark = startPosition - 1;
            }
            this.chainTail = nowChainTail;
        }
    }

    // ---- layout -------------------------------------------------------------------------------

    @Override
    public synchronized void admit(long newStartPosition, long epoch) {
        if (newStartPosition != startPosition) {
            if (positions.count() > 0) {
                throw new IllegalStateException("cannot re-base set " + setName + " from "
                        + startPosition + " to " + newStartPosition + ": it already holds "
                        + positions.count() + " positions");
            }
            startPosition = newStartPosition;
            positions = new PositionIndex(newStartPosition);
            commitMark = newStartPosition - 1;
        }
        if (epoch > minEpoch) {
            minEpoch = epoch;
        }
        currentEpoch = Math.max(currentEpoch, epoch);
        admitted = true;
    }

    // ---- liveness -----------------------------------------------------------------------------

    /**
     * The primary publishes marks; a backup never does. There is no election -- the role is fixed
     * by the layout, so this is a constant rather than something that has to be discovered.
     */
    @Override
    public boolean isLeaderReady() {
        return primary && admitted;
    }

    @Override
    public boolean isLeader() {
        return primary && admitted;
    }

    @Override
    public void close() throws IOException {
        IndexJournal j = journal;
        journal = null;
        if (j != null) {
            j.close();
        }
        log.close();
    }

    /**
     * Writes one position's location down, or fails loudly.
     *
     * <p>An index that cannot be written is unrecoverable state rather than a slow path: the bytes
     * would be on disk with nothing recording which position they belong to. The Raft engine takes
     * the same line for the same reason.
     */
    private void recordAppend(long position, long byteOffset) {
        IndexJournal j = journal;
        if (j == null) {
            return;                 // closed underneath us; the server is shutting down
        }
        try {
            j.recordAppendAt(position, byteOffset);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot journal position " + position + " on " + setName, e);
        }
    }

    // ---- internals ----------------------------------------------------------------------------

    private static CompletableFuture<AppendResult> refused(Status status, long position) {
        return CompletableFuture.completedFuture(
                AppendResult.newBuilder().setStatus(status).setPosition(position).build());
    }

    private AppendResult result(Status status, long position) {
        return AppendResult.newBuilder()
                .setStatus(status).setEpoch(currentEpoch)
                .setPosition(position).setCommitMark(commitMark()).build();
    }

    /**
     * The reply to a writer that lost a position.
     *
     * <p>Unlike the other two engines this cannot name the winner: identifying them means holding
     * the winning entry in memory, and this engine keeps no tail cache. Nothing needs it. Those
     * fields exist so a client can recognise its <i>own</i> earlier attempt landing twice, which
     * is a retry artifact, and appender-level retry is disabled -- so a collision here is always
     * genuinely someone else's write, and {@code CorfuAppender} only needs to know that much to
     * move past it.
     */
    private AppendResult overwritten(long position) {
        return result(Status.ERR_OVERWRITTEN, position);
    }
}
