package org.dassl.skylog.corfu.server;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.state.PositionIndex;
import org.dassl.skylog.corfu.state.TailCache;
import org.dassl.skylog.corfu.store.BatchAccumulator;
import org.dassl.skylog.corfu.store.BatchIndex;
import org.dassl.skylog.corfu.store.InMemoryBatchIndex;
import org.dassl.skylog.corfu.store.BatchCodec;
import org.dassl.skylog.corfu.store.Locator;
import org.dassl.skylog.corfu.store.ObjectStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A replica set whose durability comes from a cloud object store rather than from replication.
 *
 * <p>One server, one bucket. There is nothing to replicate and nothing to elect, so this server is
 * the set: it is the single serialization point for write-once, and its answer is the set's answer.
 * That is closer to the paper's storage unit -- dumb, single-threaded, write-once -- than a Raft
 * group ever was, and it collapses a good deal of machinery. What it does not collapse is the gap
 * batching opens between accepting a record and storing it, which is what most of this class is
 * about.
 *
 * <p>An append is ordered, strictly:
 *
 * <ol>
 *   <li><b>Fence</b> -- refuse anything below the sealed epoch or below this set's start position.
 *   <li><b>Reserve</b> -- claim the position, deciding write-once. Serialized on {@code this}.
 *   <li><b>Buffer</b> -- hand the record to the accumulator.
 *   <li><b>Store</b> -- the accumulator writes the batch as one object.
 *   <li><b>Publish</b> -- record where it landed, which is what makes it readable.
 *   <li><b>Acknowledge</b> -- only now does the client hear that its append succeeded.
 * </ol>
 *
 * <p>Steps 2 and 5 have to be separate. Publishing at reserve time would let a seal in between
 * report a high-water mark covering records that were never stored, and the next epoch's sequencer
 * starts from that mark -- so the same position could be handed out twice. Acknowledging at
 * reserve time would be worse still: the client would be told a record is durable while its bytes
 * sit in memory.
 */
public final class ObjectStorageEngine implements AppendableEngine,
        BatchAccumulator.BatchListener {

    private static final Logger LOGGER = LoggerFactory.getLogger(ObjectStorageEngine.class);

    private final String setName;
    private final ObjectStore store;
    private final BatchAccumulator accumulator;
    private final BatchIndex batchIndex;
    private final TailCache tailCache;

    /** Where each stored position lives, and the gap-free prefix a reader is bounded by. */
    private volatile PositionIndex positions;

    /** batchSeq -> the object holding it, so a cold read knows what to fetch. */
    private final ConcurrentMap<Long, String> batchKeys = new ConcurrentHashMap<>();

    /** Decoded batch bodies, so a sequential cold scan costs one GET per object, not per record. */
    private final ObjectCache objects;

    /** Wakes parked reads when a batch is published or a commit mark arrives. */
    private final ReadableWatch readable = new ReadableWatch();

    private volatile long startPosition;
    private volatile long minEpoch;
    private volatile long currentEpoch;
    private volatile long commitMark;
    private volatile boolean chainTail;
    private volatile boolean admitted;

    /** When set, reads skip the tail cache and go to the object store, as a Kafka fetch would. */
    private final boolean bypassCacheOnRead = CorfuConfig.bypassTailCacheOnRead();

    public ObjectStorageEngine(String streamId, int shardId, String setName, ObjectStore store,
                               long startPosition, boolean chainTail, long epoch) {
        this(streamId, shardId, setName, store, new InMemoryBatchIndex(),
                startPosition, chainTail, epoch);
    }

    public ObjectStorageEngine(String streamId, int shardId, String setName, ObjectStore store,
                               BatchIndex batchIndex, long startPosition, boolean chainTail,
                               long epoch) {
        this.batchIndex = batchIndex;
        this.setName = setName;
        this.store = store;
        this.startPosition = startPosition;
        this.chainTail = chainTail;
        this.minEpoch = epoch;
        this.currentEpoch = epoch;
        this.commitMark = startPosition - 1;
        this.positions = new PositionIndex(startPosition);
        this.tailCache = new TailCache(CorfuConfig.tailCacheEntries());
        this.objects = new ObjectCache(CorfuConfig.objectCacheBytes());
        String prefix = "corfu/" + streamId + "/" + shardId + "/" + setName;
        this.accumulator = new BatchAccumulator(store, prefix,
                CorfuConfig.batchLingerMs(), CorfuConfig.batchMaxBytes(),
                CorfuConfig.batchMaxRecords(), CorfuConfig.batchMaxInFlight(), this);
    }

    // ---- write path ---------------------------------------------------------------------------

    /**
     * Accepts one record, answering once it is durable or once it is refused.
     *
     * <p>Never completes exceptionally: every outcome the server has an opinion about is a
     * {@link Status} in the reply, because the client has to be able to tell a sealed epoch from a
     * lost connection.
     */
    @Override
    public CompletableFuture<AppendResult> append(Entry entry) {
        final long position = entry.getPosition();

        // 1. Fence. Read once each -- a seal racing this is fine either way: it either shuts the
        //    append out here, or the append is already reserved and the seal's drain waits for it.
        if (entry.getEpoch() < minEpoch) {
            return refused(Status.ERR_SEALED, position);
        }
        if (position < startPosition) {
            return refused(Status.ERR_NOT_IN_SET, position);
        }

        // 2. Reserve. This is the write-once decision and the only place it is made. Synchronized
        //    because gRPC serves appends on a thread pool while PositionIndex is single-writer;
        //    under Raft the serial apply thread provided this for free.
        synchronized (this) {
            if (!positions.reserve(position)) {
                return CompletableFuture.completedFuture(overwritten(position));
            }
            if (entry.getEpoch() > currentEpoch) {
                currentEpoch = entry.getEpoch();
            }
        }

        // Cached at reserve time so a colliding writer can be told who won, and so a read that
        // arrives between the PUT and the publish is served from memory. Safe because the cache
        // never widens what is readable -- highestReadable is bounded by the contiguous prefix,
        // which only publish() advances.
        tailCache.put(entry);

        // 3-5. Buffer, store, publish. onStored runs before this future completes.
        return accumulator.add(entry, entry.getEpoch())
                .handle((ignored, error) -> {
                    if (error != null) {
                        // The position stays reserved: it was never stored, so it must not become
                        // readable, and it must not be handed out again either. It reads as a gap
                        // below maxWritten, which is what a reader fills.
                        LOGGER.warn("append at {} failed", position, error);
                        return AppendResult.newBuilder()
                                .setStatus(Status.ERR_IO).setEpoch(currentEpoch)
                                .setPosition(position).setCommitMark(commitMark()).build();
                    }
                    return AppendResult.newBuilder()
                            .setStatus(Status.OK).setEpoch(currentEpoch)
                            .setPosition(position).setCommitMark(commitMark()).build();
                });
    }

    /** Called by the accumulator once a batch's object is durable, before its records are acked. */
    @Override
    public void onStored(long batchSeq, String key, List<Entry> entries) throws IOException {
        // Durable first, in-memory second, acknowledgement last. The object already holds the
        // bytes; this row is what lets a restarted server find them again, and writing it after
        // the ack would leave a window where a client has been told its record is safe while
        // nothing durable knows where it is. Inkless commits its metadata before the produce
        // response for the same reason, and this is where the comparison pays for it.
        long first = Long.MAX_VALUE;
        long last = Long.MIN_VALUE;
        for (Entry e : entries) {
            first = Math.min(first, e.getPosition());
            last = Math.max(last, e.getPosition());
        }
        batchIndex.record(new BatchIndex.BatchRecord(
                setName, entries.get(0).getEpoch(), batchSeq, key, first, last, entries.size()));

        batchKeys.put(batchSeq, key);
        synchronized (this) {
            for (int i = 0; i < entries.size(); i++) {
                positions.commit(entries.get(i).getPosition(), Locator.of(batchSeq, i));
            }
        }
        readable.signal();
    }

    @Override
    public void onFailed(long batchSeq, List<Entry> entries, Throwable cause) {
        // Deliberately nothing. Failure handling is out of scope, matching the Raft baseline: the
        // positions stay reserved rather than being released, so they never become readable and
        // are never reissued. The contiguous prefix stops there, which surfaces as a visible stall
        // rather than as silent loss.
        LOGGER.warn("batch {} lost {} positions", batchSeq, entries.size());
    }

    // ---- seal ---------------------------------------------------------------------------------

    /**
     * Shuts out the old epoch and reports final marks.
     *
     * <p>Raising the barrier first is what makes the drain terminate: no further record can be
     * reserved, so the set of outstanding records only shrinks. Once it is empty, everything this
     * set accepted is stored and {@code maxWritten} cannot move again -- the same guarantee the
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
            accumulator.flushAndAwait(CorfuConfig.sealDrainMs());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOGGER.warn("interrupted draining set {} for seal at epoch {}", setName, newEpoch);
        }
        synchronized (this) {
            LOGGER.info("sealed set {} at epoch {} (maxWritten={}, contiguous={})",
                    setName, newEpoch, positions.maxWritten(), positions.contiguous());
            return new long[]{positions.maxWritten(), positions.contiguous()};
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
        int bytes = 0;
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

    @Override
    public Entry entryAt(long position) {
        if (!bypassCacheOnRead) {
            Entry cached = tailCache.get(position);
            if (cached != null) {
                return cached;      // the whole benchmark lands here by default
            }
        }
        long locator = positions.raftIndex(position);
        if (locator < 0) {
            return null;            // absent, or reserved and not yet stored
        }
        long batchSeq = Locator.batchSeq(locator);
        String key = batchKeys.get(batchSeq);
        if (key == null) {
            LOGGER.warn("no object recorded for batch {} holding position {}", batchSeq, position);
            return null;
        }
        try {
            byte[] object = objects.get(key);
            if (object == null) {
                object = store.get(key);
                objects.put(key, object);
            }
            return BatchCodec.recordAt(object, Locator.recordIndex(locator));
        } catch (IOException e) {
            LOGGER.warn("failed to read position {} from {}", position, key, e);
            return null;
        }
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
     * There is one server per set, so it is trivially the one that should be publishing marks --
     * subject only to being in the layout at all, which is what a standby is waiting for.
     */
    @Override
    public boolean isLeaderReady() {
        return admitted;
    }

    @Override
    public boolean isLeader() {
        return admitted;
    }

    @Override
    public void close() {
        accumulator.close();
        batchIndex.close();
        store.close();
    }

    // ---- internals ----------------------------------------------------------------------------

    private static CompletableFuture<AppendResult> refused(Status status, long position) {
        return CompletableFuture.completedFuture(
                AppendResult.newBuilder().setStatus(status).setPosition(position).build());
    }

    private AppendResult overwritten(long position) {
        AppendResult.Builder loser = AppendResult.newBuilder()
                .setStatus(Status.ERR_OVERWRITTEN).setEpoch(currentEpoch)
                .setPosition(position).setCommitMark(commitMark());
        Entry winner = tailCache.get(position);
        if (winner != null) {
            loser.setExistingWriterId(winner.getWriterId())
                    .setExistingWriterSeq(winner.getWriterSeq())
                    .setExistingJunk(winner.getJunk());
        }
        return loser.build();
    }

    /** A byte-bounded LRU of decoded batch bodies. Cold reads only; tailing reads never get here. */
    private static final class ObjectCache {
        private final long maxBytes;
        private long bytes;
        private final java.util.LinkedHashMap<String, byte[]> entries;

        ObjectCache(long maxBytes) {
            this.maxBytes = maxBytes;
            this.entries = new java.util.LinkedHashMap<>(64, 0.75f, true);
        }

        synchronized byte[] get(String key) {
            return entries.get(key);
        }

        synchronized void put(String key, byte[] body) {
            if (body.length > maxBytes) {
                return;
            }
            byte[] previous = entries.put(key, body);
            bytes += body.length - (previous == null ? 0 : previous.length);
            java.util.Iterator<Map.Entry<String, byte[]>> it = entries.entrySet().iterator();
            while (bytes > maxBytes && it.hasNext()) {
                bytes -= it.next().getValue().length;
                it.remove();
            }
        }
    }
}
