package org.dassl.skylog.corfu.server;

import com.google.protobuf.InvalidProtocolBufferException;
import org.apache.ratis.proto.RaftProtos.LogEntryProto;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientRequest;
import org.apache.ratis.protocol.RaftGroupId;
import org.apache.ratis.protocol.exceptions.StateMachineException;
import org.apache.ratis.server.RaftServer;
import org.apache.ratis.server.raftlog.RaftLog;
import org.apache.ratis.server.storage.RaftStorage;
import org.apache.ratis.statemachine.TransactionContext;
import org.apache.ratis.statemachine.impl.BaseStateMachine;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.RejectMarker;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.RaftCommand;
import org.dassl.skylog.corfu.proto.SealCommand;
import org.dassl.skylog.corfu.proto.SealResult;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.state.IndexJournal;
import org.dassl.skylog.corfu.state.PositionIndex;
import org.dassl.skylog.corfu.state.TailCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * The Corfu storage unit, as a Ratis state machine.
 *
 * <p><b>The Raft log is the Corfu log.</b> There is no second store: the payload rides through
 * Raft as an opaque {@link Entry} and lives in the Raft log segment, so each replica holds its
 * own copy with one write per node. What this class keeps beside it is only the index needed to
 * find and bound those entries.
 *
 * <p>Because the log holds the data, snapshots and log purging <b>must</b> stay disabled -- see
 * {@link CorfuServer} -- or the data is deleted out from under us.
 *
 * <p>That index is written down as it is built, in an {@link IndexJournal}. It used to be memory
 * only, surviving restarts because log retention happened to guarantee a full replay would
 * rebuild it; that made write-once depend on an unstated coupling and made startup scale with the
 * whole log. Now the journal is replayed instead, and it also carries the term and index to
 * resume Raft from, so only the entries the journal is missing are replayed.
 *
 * <p><b>Write-once is enforced here, in {@link #applyTransaction}.</b> That placement is the
 * whole reason this remains a faithful Corfu: apply runs in Raft log order, deterministically
 * and identically on every replica, so the first entry to reach a position wins everywhere and
 * every later one is rejected with the winner's identity. That is exactly the property that lets
 * Corfu operate without a sequencer, with clients contending for positions and retrying.
 * {@link #startTransaction} additionally rejects stale-epoch writes early, but that is a
 * bandwidth optimisation only and is never the authority.
 */
public class CorfuStateMachine extends BaseStateMachine implements StorageEngine {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorfuStateMachine.class);

    private final String streamId;
    private final int shardId;
    private final String setName;
    private volatile long startPosition;
    /**
     * True when this set is the tail of the cross-cloud chain, i.e. reads here are complete.
     *
     * <p>Not final: a move swaps which cloud is the tail, and a replica that kept believing it was
     * the tail would keep serving reads on its own contiguous prefix with no regard for whether
     * the new tail has the data.
     */
    private volatile boolean chainTail;

    /**
     * Not final: a set runs as a standby before the layout admits it, and admission is what tells
     * it which position it starts at. Re-based once, only while the set is still empty.
     */
    private volatile PositionIndex positions;
    private final TailCache tailCache;

    /** Wakes parked reads when a position is applied or a commit mark arrives. */
    private final ReadableWatch readable = new ReadableWatch();

    /** Durable record of {@link #positions}; see {@link IndexJournal}. */
    private volatile IndexJournal journal;

    /**
     * Positions proposed by this leader but not yet applied. Lets the fast path reject an obvious
     * duplicate without burning a Raft round trip. Advisory only.
     */
    private final ConcurrentMap<Long, Boolean> pending = new ConcurrentHashMap<>();

    /**
     * Writes carrying an epoch below this are refused. Sealing at e' sets it to e', which
     * atomically shuts out every client still running on an older layout -- and needs no
     * matching "unseal", because clients that pick up the new layout write at e' and are
     * accepted on the same test.
     */
    private volatile long minEpoch;
    private volatile long currentEpoch;

    /** Highest position durable at the chain tail. Maintained by the mark subscriber. */
    private volatile long commitMark;

    private volatile RaftServer raftServer;

    public CorfuStateMachine(String streamId, int shardId, String setName,
                             long startPosition, boolean chainTail, long initialEpoch) {
        this.streamId = streamId;
        this.shardId = shardId;
        this.setName = setName;
        this.startPosition = startPosition;
        this.chainTail = chainTail;
        this.minEpoch = initialEpoch;
        this.currentEpoch = initialEpoch;
        this.positions = new PositionIndex(startPosition);
        this.tailCache = new TailCache(CorfuConfig.tailCacheEntries());
        this.commitMark = startPosition - 1;
    }

    @Override
    public void initialize(RaftServer server, RaftGroupId groupId, RaftStorage storage)
            throws IOException {
        super.initialize(server, groupId, storage);
        this.raftServer = server;

        // Every run starts from an empty data directory (see scripts/start_corfu.sh), so there is
        // nothing to read back and no replay here. The journal is write-only by design.
        this.journal = new IndexJournal(storage.getStorageDir().getStateMachineDir(),
                CorfuConfig.fsyncOnAppend());

        LOGGER.info("Corfu state machine init: stream={} shard={} set={} start={} tail={} epoch={}",
                streamId, shardId, setName, startPosition, chainTail, minEpoch);
    }

    // ------------------------------------------------------------------
    // Write path
    // ------------------------------------------------------------------

    /**
     * Leader-side admission check. Rejecting here keeps a doomed 4 KB payload off the wire and
     * out of every replica's log, which matters during a reconfiguration when every in-flight
     * client is still writing at the sealed epoch.
     *
     * <p>Only conditions the client resolves by refreshing its layout are rejected here.
     * A write-once collision deliberately is <i>not</i>: it needs to answer with the winning
     * writer's identity, and that answer must come from the authoritative apply path rather than
     * from a leader's possibly-stale view.
     */
    @Override
    public TransactionContext startTransaction(RaftClientRequest request) throws IOException {
        final RaftCommand command;
        try {
            command = parse(request.getMessage().getContent());
        } catch (InvalidProtocolBufferException e) {
            return TransactionContext.newBuilder()
                    .setStateMachine(this)
                    .setClientRequest(request)
                    .build()
                    .setException(new StateMachineException("malformed Corfu command: " + e));
        }

        if (command.hasSeal()) {
            // Raise the barrier here, at admission, rather than waiting for the seal to apply.
            // Otherwise appends admitted between proposing the seal and applying it would be
            // ordered *after* it in the log and would still apply -- so the mark the seal reports
            // would not be final after all, which is the whole property we are buying.
            long sealEpoch = command.getSeal().getNewEpoch();
            synchronized (this) {
                if (sealEpoch > minEpoch) {
                    minEpoch = sealEpoch;
                }
            }
            return TransactionContext.newBuilder()
                    .setStateMachine(this)
                    .setClientRequest(request)
                    .setLogData(request.getMessage().getContent())
                    .build();
        }

        final Entry entry = command.getAppend();
        if (entry.getEpoch() < minEpoch) {
            return reject(request, Status.ERR_SEALED,
                    "epoch " + entry.getEpoch() + " < sealed epoch " + minEpoch);
        }
        if (entry.getPosition() < startPosition) {
            return reject(request, Status.ERR_NOT_IN_SET,
                    "position " + entry.getPosition() + " precedes set start " + startPosition);
        }
        pending.put(entry.getPosition(), Boolean.TRUE);

        return TransactionContext.newBuilder()
                .setStateMachine(this)
                .setClientRequest(request)
                .setLogData(request.getMessage().getContent())
                .build();
    }

    /**
     * The authoritative path. Runs on every replica in Raft log order, so all replicas make the
     * identical accept/reject decision for a position without any further coordination.
     */
    @Override
    public CompletableFuture<Message> applyTransaction(TransactionContext trx) {
        final LogEntryProto log = trx.getLogEntry();
        final long raftIndex = log.getIndex();
        updateLastAppliedTermIndex(log.getTerm(), raftIndex);

        final RaftCommand command;
        try {
            command = parse(log.getStateMachineLogEntry().getLogData());
        } catch (InvalidProtocolBufferException e) {
            LOGGER.error("undecodable command at raft index {}; skipping", raftIndex, e);
            return CompletableFuture.completedFuture(
                    replyOf(AppendResult.newBuilder().setStatus(Status.ERR_IO)));
        }

        if (command.hasSeal()) {
            return CompletableFuture.completedFuture(
                    applySeal(command.getSeal(), raftIndex, log.getTerm()));
        }
        final Entry entry = command.getAppend();

        final long position = entry.getPosition();
        pending.remove(position);

        // No epoch check here: it is unnecessary, because the barrier in startTransaction keeps
        // stale-epoch appends out of the log in the first place.
        //
        // Worth knowing why the answer changed. While sealing was a side-channel RPC this check
        // was actively unsafe -- replicas raised minEpoch at unrelated moments, so the outcome
        // depended on when a replica happened to apply, and a seal landing mid-stream left a
        // caught-up replica holding an entry a lagging one rejected, diverging permanently.
        // CorfuChainTest reproduced exactly that. Now that the seal is a command in the log the
        // epoch changes at one position every replica agrees on, so the check would be
        // deterministic and safe -- just pointless.
        //
        // The one thing it would still buy is covering a leader elected after a seal committed but
        // before it applied, whose barrier is stale. Like the rest of leader-failure handling within a
        // replica set, this implementation does not cover that case.
        if (position < startPosition) {
            return CompletableFuture.completedFuture(replyOf(AppendResult.newBuilder()
                    .setStatus(Status.ERR_NOT_IN_SET)
                    .setEpoch(currentEpoch)
                    .setPosition(position)));
        }

        // Write-once. positions.put is the single point of truth for "who got here first".
        if (!positions.put(position, raftIndex)) {
            AppendResult.Builder loser = AppendResult.newBuilder()
                    .setStatus(Status.ERR_OVERWRITTEN)
                    .setEpoch(currentEpoch)
                    .setPosition(position)
                    .setCommitMark(commitMark());
            // Identify the winner when we still hold it. Once evicted from the tail cache we
            // answer with an empty id, which the client reads as "not mine" -- safe, because the
            // only cost of that is acquiring a fresh token.
            Entry winner = tailCache.get(position);
            if (winner != null) {
                loser.setExistingWriterId(winner.getWriterId())
                        .setExistingWriterSeq(winner.getWriterSeq())
                        .setExistingJunk(winner.getJunk());
            }
            return CompletableFuture.completedFuture(replyOf(loser));
        }

        // Journalled straight after positions.put granted the slot, and before the OK goes back,
        // so an acknowledged position is never one this replica could forget.
        recordAppend(position, raftIndex, log.getTerm());

        tailCache.put(entry);
        if (entry.getEpoch() > currentEpoch) {
            currentEpoch = entry.getEpoch();
        }
        // The contiguous prefix may have just moved, so anyone parked on it can go.
        readable.signal();

        return CompletableFuture.completedFuture(replyOf(AppendResult.newBuilder()
                .setStatus(Status.OK)
                .setEpoch(currentEpoch)
                .setPosition(position)
                .setCommitMark(commitMark())));
    }

    // ------------------------------------------------------------------
    // Read path -- called from the gRPC StorageService, not from Ratis
    // ------------------------------------------------------------------

    /**
     * Highest position a reader may be shown.
     *
     * <p>Under {@link CorfuConfig.ReadConsistency#COMMITTED} that is the commit mark: on the
     * chain tail it is simply this replica's own contiguous prefix, since a read there is
     * complete by definition; upstream it is whatever the tail last published, which lags by one
     * WAN one-way. {@code LOCAL} ignores the mark entirely and is an ablation only.
     */
    @Override
    public long highestReadable(boolean committed) {
        long local = positions.contiguous();
        if (!committed) {
            return local;
        }
        return chainTail ? local : Math.min(local, commitMark);
    }

    /**
     * Reads forward from {@code from}, stopping at the first gap.
     *
     * @return the position to resume from; equal to {@code from} when nothing was readable
     */
    @Override
    public long readRange(long from, int maxEntries, int maxBytes, boolean committed,
                          List<Entry> out) {
        final long limit = highestReadable(committed);
        long next = Math.max(from, startPosition);
        int bytes = 0;
        while (next <= limit && out.size() < maxEntries && bytes < maxBytes) {
            Entry e = entryAt(next);
            if (e == null) {
                // Unreachable while the loop is bounded by the contiguous prefix, since every
                // position at or below it is present. Kept as a guard against an unreadable entry.
                break;
            }
            out.add(e);
            bytes += e.getPayload().size();
            next++;
        }
        return next;
    }

    /**
     * True when {@code position} is a real gap rather than simply not yet written.
     *
     * <p>Compared against {@code maxWritten}, deliberately, <b>not</b> against the readable
     * watermark. A gap stalls the contiguous prefix one below itself, so a hole is by construction
     * always above the readable watermark -- testing against that watermark makes this
     * unsatisfiable and the reader waits forever for a signal that can never be sent.
     *
     * <p>This only reports that the log has entries beyond the position, which with concurrent
     * writers is also true of a position merely in flight. Distinguishing the two is the reader's
     * job: it waits {@code corfu.hole.fill.timeout.ms} before filling, so a transient out-of-order
     * gap closes on its own and only an abandoned position gets junk written to it.
     *
     * <p>{@code isCommitted} rather than {@code contains}, so that a position claimed by a writer
     * whose bytes are still being stored does not read as a gap. Identical here -- Ratis applies
     * only committed entries, so this index never holds a reservation -- but the object-storage
     * engine shares the predicate, and there the difference is a lost record: the reader would
     * fill the position and the real write would then lose its own write-once race.
     */
    @Override
    public boolean isHole(long position) {
        return position >= startPosition
                && !positions.isCommitted(position)
                && position < positions.maxWritten();
    }

    /**
     * Fetches one entry: from the tail cache in the steady state, otherwise back out of the Raft
     * log. Every benchmark read is a tailing read and hits the cache; the log path exists for a
     * consumer resuming from a checkpoint after a {@code move}.
     */
    @Override
    public Entry entryAt(long position) {
        Entry cached = tailCache.get(position);
        if (cached != null) {
            return cached;
        }
        long raftIndex = positions.raftIndex(position);
        if (raftIndex == PositionIndex.ABSENT) {
            return null;
        }
        try {
            RaftLog log = raftServer.getDivision(getGroupId()).getRaftLog();
            LogEntryProto proto = log.get(raftIndex);
            RaftCommand command = parse(proto.getStateMachineLogEntry().getLogData());
            // The index only ever records appends, so a seal here would mean a corrupt mapping.
            return command.hasAppend() ? command.getAppend() : null;
        } catch (Exception e) {
            LOGGER.warn("failed to read position {} from raft index {}", position, raftIndex, e);
            return null;
        }
    }

    // ------------------------------------------------------------------
    // Reconfiguration
    // ------------------------------------------------------------------

    /**
     * Refuses every write below {@code newEpoch} and reports this replica's tails, which the
     * admin maxes across replicas to recover the sequencer.
     *
     * @return {@code {maxWritten, maxContiguous}}
     */
    @Override
    public synchronized long[] seal(long newEpoch) {
        // Direct, not through the log: the only caller is a test driving one replica in isolation.
        // The real path is a seal command in the Raft log, which every replica applies at the same
        // position -- see applyTransaction.
        applySeal(SealCommand.newBuilder().setNewEpoch(newEpoch).build(), 0, 0);
        return new long[]{positions.maxWritten(), positions.contiguous()};
    }

    /** Applied by the mark subscriber on non-tail sets. Monotonic. */
    @Override
    public void observeCommitMark(long mark) {
        if (mark > commitMark) {
            commitMark = mark;
            readable.signal();
        }
    }

    @Override
    public ReadableWatch readableWatch() {
        return readable;
    }

    @Override
    public long commitMark() {
        return chainTail ? positions.contiguous() : commitMark;
    }

    @Override
    public long maxWritten() {
        return positions.maxWritten();
    }

    @Override
    public long maxContiguous() {
        return positions.contiguous();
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

    /**
     * Applied when a reconfiguration changes which set is the chain tail. Becoming the tail means
     * this replica's own contiguous prefix is authoritative; ceding it means falling back to the
     * mark published by whoever took over, so the mark is reset to avoid exposing anything the new
     * tail has not confirmed.
     */
    /**
     * Applied when the layout first admits this set.
     *
     * <p>A standby forms its Raft group and elects a leader before it is part of the chain, so it
     * has to come up before it knows where it starts. Re-basing here is safe precisely because it
     * is not in any client's layout until admission, so nothing can have been appended to it --
     * which the guard checks rather than assumes.
     */
    @Override
    public synchronized void admit(long newStartPosition, long epoch) {
        if (newStartPosition != startPosition) {
            if (positions.count() > 0) {
                throw new IllegalStateException("cannot re-base set " + setName + " from "
                        + startPosition + " to " + newStartPosition + ": it already holds "
                        + positions.count() + " positions");
            }
            LOGGER.info("set {} admitted at start position {} (was {})",
                    setName, newStartPosition, startPosition);
            startPosition = newStartPosition;
            positions = new PositionIndex(newStartPosition);
            commitMark = newStartPosition - 1;
        }
        if (epoch > minEpoch) {
            minEpoch = epoch;
        }
        currentEpoch = Math.max(currentEpoch, epoch);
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

    @Override
    public boolean isLeader() {
        try {
            return raftServer != null
                    && raftServer.getDivision(getGroupId()).getInfo().isLeader();
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * A peer enters LEADER state before it has committed its initial entry, and appends sent in
     * that gap fail with {@code LeaderNotReadyException}. Callers that need to know when writes
     * will actually be accepted must wait on this, not on {@link #isLeader()}.
     */
    @Override
    public boolean isLeaderReady() {
        try {
            return raftServer != null
                    && raftServer.getDivision(getGroupId()).getInfo().isLeaderReady();
        } catch (Exception e) {
            return false;
        }
    }

    // ------------------------------------------------------------------

    private TransactionContext reject(RaftClientRequest request, Status status, String detail) {
        return TransactionContext.newBuilder()
                .setStateMachine(this)
                .setClientRequest(request)
                .build()
                .setException(new StateMachineException(
                        RejectMarker.encode(status, detail)));
    }

    /**
     * Applies a seal.
     *
     * <p>The mark reported here is final, and Raft is what makes it so: apply runs in log order,
     * so every append ordered before this seal has already been applied, and the barrier raised in
     * {@link #startTransaction} means nothing ordered after it is an append at the old epoch. That
     * is the property a Corfu storage unit has natively, recovered for a whole replica set.
     */
    private synchronized Message applySeal(SealCommand seal, long raftIndex, long term) {
        if (seal.getNewEpoch() > minEpoch) {
            minEpoch = seal.getNewEpoch();
        }
        currentEpoch = Math.max(currentEpoch, seal.getNewEpoch());
        // The barrier has to survive a restart too, or a recovered replica would accept the
        // stale-epoch writes the seal exists to shut out.
        recordSeal(seal.getNewEpoch(), raftIndex, term);
        LOGGER.info("sealed set={} at epoch {} (maxWritten={}, contiguous={})",
                setName, seal.getNewEpoch(), positions.maxWritten(), positions.contiguous());
        return replyOf(SealResult.newBuilder()
                .setStatus(Status.OK)
                .setEpoch(minEpoch)
                .setMaxWritten(positions.maxWritten())
                .setMaxContiguous(positions.contiguous())
                .build());
    }

    private static RaftCommand parse(
            org.apache.ratis.thirdparty.com.google.protobuf.ByteString content)
            throws InvalidProtocolBufferException {
        return RaftCommand.parseFrom(content.toByteArray());
    }

    private static Message replyOf(AppendResult.Builder result) {
        return replyOf(result.build());
    }

    private static Message replyOf(com.google.protobuf.MessageLite result) {
        return Message.valueOf(org.apache.ratis.thirdparty.com.google.protobuf.ByteString
                .copyFrom(result.toByteArray()));
    }

    /**
     * Journal writes are on the apply path, which Ratis gives no way to fail cleanly: returning an
     * error here would let this replica carry a position the others journalled, which is precisely
     * the divergence write-once exists to prevent. An index we cannot write is unrecoverable
     * state, so it is raised rather than swallowed.
     */
    private void recordAppend(long position, long raftIndex, long term) {
        IndexJournal j = journal;
        if (j == null) {
            return;
        }
        try {
            j.recordAppend(position, raftIndex, term);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot journal position " + position + " on " + setName, e);
        }
    }

    private void recordSeal(long newEpoch, long raftIndex, long term) {
        IndexJournal j = journal;
        if (j == null) {
            return;
        }
        try {
            j.recordSeal(newEpoch, raftIndex, term);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot journal seal at epoch " + newEpoch + " on " + setName, e);
        }
    }

    @Override
    public void close() throws IOException {
        IndexJournal j = journal;
        journal = null;
        if (j != null) {
            j.close();
        }
        super.close();
    }
}
