package org.dassl.skylog.corfu.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.HdrHistogram.Histogram;
import org.dassl.skylog.client.ClientAppender;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.SequencerGrpc;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.StreamId;
import org.dassl.skylog.corfu.proto.TokenRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The Corfu write path: one position from the sequencer, then chain-replicate it home, then mirror.
 *
 * <p>Those three hops are serial and each crosses the WAN, which is the whole comparison against
 * SkyLog's parallel fan-out. Replication <i>within</i> each cloud is Ratis's job, so a single
 * {@link SetClient#append} covers a whole replica set, whichever engine is behind it.
 *
 * <p><b>This class never completes its future exceptionally.</b> {@code SkyLogProducer} catches
 * only {@code RuntimeException} around {@code send(..).get()}, so a checked
 * {@code ExecutionException} would escape to the thread's outer handler and kill that producer
 * thread for the rest of the run, silently reducing offered load. Failures are negative
 * sentinels, and retry/backoff happens in here because the producer's {@code continue} has no
 * sleep of its own.
 */
public class CorfuAppender implements ClientAppender {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorfuAppender.class);

    // ---- optional per-phase timing; see corfu.trace.phases ----
    private static final boolean TRACE = CorfuConfig.tracePhases();
    private static final Histogram TOKEN_US = new Histogram(3);
    private static final Histogram HOME_US = new Histogram(3);
    private static final Histogram MIRROR_US = new Histogram(3);

    static {
        if (TRACE) {
            Runtime.getRuntime().addShutdownHook(new Thread(CorfuAppender::dumpPhases));
        }
    }

    private static void record(Histogram h, long startNs) {
        long us = (System.nanoTime() - startNs) / 1000;
        synchronized (h) {
            h.recordValue(Math.max(us, 0));
        }
    }

    private static void dumpPhases() {
        System.out.println("\n=== append phase breakdown (microseconds) ===");
        System.out.printf("%-22s %8s %8s %8s %8s %10s%n",
                "phase", "count", "p50", "p90", "p99", "mean");
        for (Object[] row : new Object[][]{
                {"1 sequencer token", TOKEN_US},
                {"2 home set (Raft)", HOME_US},
                {"3 mirror set (Raft)", MIRROR_US}}) {
            Histogram h = (Histogram) row[1];
            synchronized (h) {
                if (h.getTotalCount() == 0) {
                    continue;
                }
                System.out.printf("%-22s %8d %8d %8d %8d %10.0f%n", row[0], h.getTotalCount(),
                        h.getValueAtPercentile(50), h.getValueAtPercentile(90),
                        h.getValueAtPercentile(99), h.getMean());
            }
        }
    }

    /** Matches SkyLog's convention so {@code if (offset < 0) continue} keeps working unchanged. */
    private static final long SEALED = -2L;
    private static final long FAILED = -1L;

    /**
     * Internal only, never returned to a caller: this position was already taken by another
     * client, so the append has to move to the next one. Only reachable with the sequencer
     * disabled -- with one running, positions are handed out uniquely and a collision would be a
     * bug rather than contention.
     */
    private static final long CONTENDED = -3L;

    /** Bounds the sequencer-free probe so a pathological run cannot spin forever. */
    private static final int MAX_COLLISIONS = 64;

    private final String streamId;
    private final int shardId;
    private final String clientId;
    private final StreamId streamKey;

    private final LayoutSource layouts;
    private final AtomicLong writerSeq = new AtomicLong();
    /** Sequencer-free mode only: the position this client will try next. */
    private final AtomicLong contentionGuess = new AtomicLong();

    /** Swapped wholesale when the layout advances; see {@link #rebind}. */
    private volatile Bindings bindings;

    private volatile long commitMark = -1L;

    /**
     * Non-null only when {@code corfu.client.batch.linger.ms} is set. Bound to the bindings in
     * force when it was created, which is safe because a batch that spans a reconfiguration is
     * refused at the server and each of its records gets its own SEALED sentinel.
     */
    private final ClientBatcher batcher;
    /** Refused because the epoch was sealed, and failed for any other reason. Both reported at
     * close rather than swallowed, since with no retry they are records the run did not write. */
    private final AtomicLong sealedAppends = new AtomicLong();
    private final AtomicLong failedAppends = new AtomicLong();

    public CorfuAppender(String streamId, int shardId, LayoutSource layouts, String clientId) {
        this.streamId = streamId;
        this.shardId = shardId;
        this.clientId = clientId;
        this.layouts = layouts;
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
        this.bindings = new Bindings(streamId, shardId, layouts.current());

        long linger = CorfuConfig.clientBatchLingerMs();
        if (linger > 0) {
            // The writer closes over `bindings` by reading the field each time, so a rebind after
            // a reconfiguration is picked up by the next batch rather than by the one in flight.
            this.batcher = new ClientBatcher(linger, CorfuConfig.clientBatchMaxRecords(),
                    CorfuConfig.clientBatchMaxBytes(),
                    entries -> writeChain(bindings, entries));
            LOGGER.info("{} client-side batching on: linger={}ms, max {} records / {} bytes "
                            + "-- this reproduces a comparator's producer-side accumulator and is "
                            + "not this design's own behaviour",
                    clientId, linger, CorfuConfig.clientBatchMaxRecords(),
                    CorfuConfig.clientBatchMaxBytes());
        } else {
            this.batcher = null;
        }
    }

    @Override
    public CompletableFuture<Long> send(byte[] bytes) {
        return attempt(bytes);
    }

    /**
     * One attempt, always. A refused append is refused, not re-driven.
     *
     * <p>Retrying here cannot be transparent, because {@link #acquirePosition} runs again and the
     * payload lands at a <i>different</i> position. That has two costs the measurement cannot
     * absorb: an append already accepted at home but refused at the mirror ends up stored twice,
     * and a reconfiguration parks a whole pipeline of appends and then completes them at once,
     * which draws a throughput spike above the offered rate that says nothing about the system.
     *
     * <p>Ratis still retries underneath, and that is fine: it resends the same request under the
     * same call id, deduplicated by the server's retry cache, so it is idempotent and invisible.
     * It is also what absorbs the NotLeaderException redirects every client hits on first contact
     * with a set. The rule is that idempotent retries stay and non-idempotent ones go.
     */
    private CompletableFuture<Long> attempt(byte[] payload) {
        return attempt(payload, 0);
    }

    private CompletableFuture<Long> attempt(byte[] payload, int collisions) {
        final Bindings bound = bindings;
        return acquirePosition(bound)
                .thenCompose(position -> position < 0
                        ? CompletableFuture.completedFuture(position)
                        : send(bound, position, payload))
                // Losing a write-once race is not a failure, it is how Corfu orders contending
                // clients. Advancing past the taken position is safe in a way a post-seal retry is
                // not: the loser was accepted nowhere, so there is no copy to duplicate and no
                // parked pipeline to discharge in a burst. Only reachable without a sequencer.
                .thenCompose(position -> position == CONTENDED
                        ? (collisions < MAX_COLLISIONS
                                ? attempt(payload, collisions + 1)
                                : CompletableFuture.completedFuture(FAILED))
                        : CompletableFuture.completedFuture(position))
                // Nothing exceptional may reach the caller: SkyLogProducer catches only
                // RuntimeException around get(), so a checked ExecutionException would kill the
                // producer thread for the rest of the run.
                .exceptionally(t -> {
                    LOGGER.debug("append failed", t);
                    if (isAlreadyClosed(t)) {
                        // Ratis retires a client once its own retry policy is exhausted. Rebuilding
                        // is not an append retry -- it repairs the connection for later appends.
                        rebind(layouts.current(), true);
                    }
                    failedAppends.incrementAndGet();
                    return FAILED;
                });
    }

    /**
     * Ships one record, alone or with company.
     *
     * <p>Without a client batcher this is one entry down the chain, which is the design's own
     * behaviour: a position is known, so there is nothing to wait for. With one configured, the
     * entry waits for a batch, which is how a diskless Kafka's producer-side accumulator is
     * reproduced for comparison.
     */
    private CompletableFuture<Long> send(Bindings bound, long position, byte[] payload) {
        Entry entry = entryFor(bound, position, payload);
        ClientBatcher b = batcher;
        if (b == null) {
            return writeChain(bound, List.of(entry)).thenApply(list -> list.get(0));
        }
        return b.add(entry);
    }

    /** Best effort: picks up a newer layout if there is one, without blocking this append. */
    private void refreshAndRebind(Bindings stale) {
        Layout fresh = layouts.refresh();
        if (fresh.epoch() > stale.epoch) {
            rebind(fresh, false);
        }
    }

    /**
     * Home first, then mirror, strictly ordered, for a whole batch at once.
     *
     * <p>Each entry keeps its own position and its own outcome: the chain is what is batched, not
     * the ordering. A record refused at either hop yields its own sentinel and leaves the rest of
     * the batch alone.
     */
    private CompletableFuture<List<Long>> writeChain(Bindings bound, List<Entry> entries) {
        final long homeStart = TRACE ? System.nanoTime() : 0L;
        return bound.home.appendAll(entries).thenCompose(homeResults -> {
            if (TRACE) {
                record(HOME_US, homeStart);
            }
            List<Entry> forMirror = new ArrayList<>(entries.size());
            List<Long> outcome = new ArrayList<>(entries.size());
            for (int i = 0; i < entries.size(); i++) {
                Status st = observe(homeResults.get(i));
                if (st == Status.OK) {
                    outcome.add(null);                 // decided at the mirror
                    forMirror.add(entries.get(i));
                } else {
                    outcome.add(sentinelFor(st, bound));
                }
            }
            if (bound.mirror == null || forMirror.isEmpty()) {
                for (int i = 0; i < outcome.size(); i++) {
                    if (outcome.get(i) == null) {
                        outcome.set(i, entries.get(i).getPosition());
                    }
                }
                return CompletableFuture.completedFuture(outcome);
            }
            final long mirrorStart = TRACE ? System.nanoTime() : 0L;
            return bound.mirror.appendAll(forMirror).thenApply(mirrorResults -> {
                if (TRACE) {
                    record(MIRROR_US, mirrorStart);
                }
                int m = 0;
                for (int i = 0; i < outcome.size(); i++) {
                    if (outcome.get(i) != null) {
                        continue;                      // already refused at home
                    }
                    Status st = observe(mirrorResults.get(m++));
                    outcome.set(i, st == Status.OK
                            ? entries.get(i).getPosition() : sentinelFor(st, bound));
                }
                return outcome;
            });
        });
    }

    /** Builds the entry for one record, with the position the sequencer just assigned. */
    private Entry entryFor(Bindings bound, long position, byte[] payload) {
        return Entry.newBuilder()
                .setPosition(position)
                .setEpoch(bound.epoch)
                .setPayload(ByteString.copyFrom(payload))   // verbatim: first 8 bytes are a timestamp
                .setWriterId(clientId)
                .setWriterSeq(writerSeq.incrementAndGet())
                .build();
    }

    /**
     * Harvests the commit mark that rides back on every reply, and returns the status.
     *
     * <p>The mark is how {@code getWatermarkOffset} learns how far the log is globally durable;
     * it is monotonic, so a reply that arrives out of order simply does not move it.
     */
    private Status observe(AppendResult result) {
        if (result.getCommitMark() > commitMark) {
            commitMark = result.getCommitMark();
        }
        return result.getStatus();
    }

    private long sentinelFor(Status status, Bindings bound) {
        switch (status) {
            case ERR_OVERWRITTEN:
                // Someone else holds this position. Reported up so attempt() can move past it.
                return CONTENDED;
            case ERR_SEALED:
            case ERR_WRONG_EPOCH:
                // Refuse this append, but pick up the new layout so the next one goes to the right
                // place. Refreshes are coalesced, so a seal that rejects every in-flight append
                // still costs one read of the layout store.
                refreshAndRebind(bound);
                sealedAppends.incrementAndGet();
                return SEALED;
            default:
                failedAppends.incrementAndGet();
                return FAILED;
        }
    }

    /**
     * One sequencer round trip per append, with no batching and no local pool.
     *
     * <p>That round trip is a real part of Corfu's append latency; reserving several positions at
     * once would amortize it away and understate the cost of the design. It also bounds hole
     * creation, since a client can only ever abandon the one position it is using.
     *
     * @return the position, or a negative sentinel
     */
    private CompletableFuture<Long> acquirePosition(Bindings bound) {
        if (!CorfuConfig.sequencerEnabled()) {
            // Sequencer-free operation: probe upward and let write-once settle collisions.
            // Correct precisely because storage is write-once -- just contended.
            return CompletableFuture.completedFuture(contentionGuess.getAndIncrement());
        }
        TokenRequest request = TokenRequest.newBuilder()
                .setId(streamKey)
                .setEpoch(bound.epoch)
                .setClientId(clientId)
                .build();
        final long t0 = TRACE ? System.nanoTime() : 0L;
        return GrpcFutures.toCompletable(bound.sequencer.nextToken(request))
                .thenApply(reply -> {
                    if (TRACE) {
                        record(TOKEN_US, t0);
                    }
                    return reply.getStatus() == Status.OK
                            ? reply.getPosition()
                            : sentinelFor(reply.getStatus(), bound);
                });
    }

    /**
     * Swaps every connection to match {@code layout}. A {@code move} relocates the sequencer as
     * well as the roles, so the sequencer channel is rebuilt here too, not just the Raft clients.
     */
    private synchronized void rebind(Layout layout, boolean force) {
        Bindings existing = bindings;
        if (!force && existing.epoch >= layout.epoch()) {
            return;   // another thread already rebound to this epoch or later
        }
        LOGGER.info("rebinding {} from epoch {} to {}", clientId, existing.epoch, layout.epoch());
        bindings = new Bindings(streamId, shardId, layout);
        existing.close();
    }

    /**
     * The chain tail's acknowledgement already means globally durable, so this is exactly
     * {@link #send} plus the wait -- there is no second round of confirmation to do.
     */
    @Override
    public long sendAllSync(byte[] bytes) {
        return send(bytes).join();
    }

    @Override
    public long getWatermarkOffset() {
        return commitMark;
    }

    @Override
    public void close() {
        close(true);
    }

    @Override
    public void close(boolean normalClose) {
        if (batcher != null) {
            batcher.close();   // flush whatever is still waiting for company
        }
        long refused = sealedAppends.get();
        long failed = failedAppends.get();
        if (refused > 0 || failed > 0) {
            LOGGER.info("{} refused {} appends while sealed, {} failed otherwise",
                    clientId, refused, failed);
        }
        // Because a position is fetched per append and used immediately, a client can abandon at
        // most one -- the append in flight when it was closed or sealed out. That becomes a hole,
        // which the reader fills; correct Corfu behaviour rather than a leak.
        bindings.close();
    }

    private static CompletableFuture<Void> after(long millis) {
        return CompletableFuture.supplyAsync(() -> null,
                CompletableFuture.delayedExecutor(millis, TimeUnit.MILLISECONDS));
    }

    private static boolean isAlreadyClosed(Throwable t) {
        for (Throwable c = t; c != null && c.getCause() != c; c = c.getCause()) {
            if (c instanceof org.apache.ratis.protocol.exceptions.AlreadyClosedException) {
                return true;
            }
        }
        return false;
    }

    /** Everything tied to one epoch's layout, replaced as a unit so no request straddles two. */
    private static final class Bindings {
        final long epoch;
        final ManagedChannel sequencerChannel;
        final SequencerGrpc.SequencerFutureStub sequencer;
        final SetClient home;
        final SetClient mirror;   // null until a dup has added a mirror set

        Bindings(String streamId, int shardId, Layout layout) {
            this.epoch = layout.epoch();
            String[] hostPort = layout.sequencerEndpoint().split(":");
            this.sequencerChannel = ManagedChannelBuilder
                    .forAddress(hostPort[0], Integer.parseInt(hostPort[1]))
                    .usePlaintext()
                    .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                    .build();
            this.sequencer = SequencerGrpc.newFutureStub(sequencerChannel);
            this.home = SetClients.newClient(streamId, shardId, layout.home(), layout);
            ReplicaSet mirrorSet = layout.mirror();
            this.mirror = mirrorSet == null ? null
                    : SetClients.newClient(streamId, shardId, mirrorSet, layout);
        }

        void close() {
            closeQuietly(home);
            closeQuietly(mirror);
            try {
                sequencerChannel.shutdownNow();
            } catch (Exception e) {
                LOGGER.debug("sequencer channel shutdown failed", e);
            }
        }

        private static void closeQuietly(SetClient client) {
            if (client == null) {
                return;
            }
            try {
                client.close();
            } catch (Exception e) {
                LOGGER.debug("set client close failed", e);
            }
        }
    }
}
