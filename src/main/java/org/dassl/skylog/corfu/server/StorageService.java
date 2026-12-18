package org.dassl.skylog.corfu.server;

import io.grpc.stub.StreamObserver;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.proto.Consistency;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.MarkAck;
import org.dassl.skylog.corfu.proto.MarkUpdate;
import org.dassl.skylog.corfu.proto.ReadRangeReply;
import org.dassl.skylog.corfu.proto.ReadRangeRequest;
import org.dassl.skylog.corfu.proto.StateReply;
import org.dassl.skylog.corfu.proto.StateRequest;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.StorageUnitGrpc;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.concurrent.TimeUnit;
import java.util.List;

/**
 * Everything a Corfu storage unit does outside the replicated log: range reads, state, and
 * receiving commit marks.
 *
 * <p>Appends and seals both go through Ratis, so neither appears here. Sealing in particular has
 * to be ordered against appends to report a final high-water mark, which only the log can do.
 *
 * <p>Reads are served from this replica's own copy, which is the point: a consumer in the same
 * cloud pays one intra-datacenter hop rather than crossing the WAN.
 */
public class StorageService extends StorageUnitGrpc.StorageUnitImplBase {

    private static final Logger LOGGER = LoggerFactory.getLogger(StorageService.class);

    private final StorageEngine stateMachine;

    public StorageService(StorageEngine stateMachine) {
        this.stateMachine = stateMachine;
    }

    /**
     * Reads forward from a cursor, blocking briefly when caught up.
     *
     * <p>The long poll is load-bearing rather than a nicety: {@code SkyLogConsumer}'s read loop
     * has no sleep of its own, so returning immediately on an empty log turns the consumer into
     * a spin loop that distorts every measurement on the box.
     */
    @Override
    public void readRange(ReadRangeRequest request, StreamObserver<ReadRangeReply> observer) {
        if (request.getEpoch() < stateMachine.minEpoch()) {
            observer.onNext(ReadRangeReply.newBuilder()
                    .setStatus(Status.ERR_WRONG_EPOCH)
                    .setEpoch(stateMachine.minEpoch())
                    .setNextPosition(request.getFrom())
                    .build());
            observer.onCompleted();
            return;
        }

        final boolean committed = request.getConsistency() != Consistency.LOCAL;
        final int maxEntries = request.getMaxEntries() > 0 ? request.getMaxEntries() : 1000;
        final int maxBytes = request.getMaxBytes() > 0
                ? Math.min(request.getMaxBytes(), CorfuConfig.maxReadBytes())
                : CorfuConfig.maxReadBytes();

        final List<Entry> entries = new ArrayList<>(Math.min(maxEntries, 1024));
        long next = stateMachine.readRange(request.getFrom(), maxEntries, maxBytes,
                committed, entries);

        // Not enough yet: wait out the caller's budget rather than answering short straight away.
        //
        // minEntries is Kafka's fetch.min.bytes in records, and defaults to 1 -- which makes this
        // condition "is it empty?", the behaviour before the knob existed and the one Kafka's own
        // default has. Above 1 a fetch waits for a batch to build, trading latency for size.
        final int minEntries = Math.max(1, request.getMinEntries());
        if (entries.size() < minEntries && request.getWaitMs() > 0) {
            final ReadableWatch watch = stateMachine.readableWatch();
            long remaining = TimeUnit.MILLISECONDS.toNanos(request.getWaitMs());
            while (entries.size() < minEntries && remaining > 0) {
                // The generation is read before the log is, so an advance landing between the two
                // is not lost -- that would park this fetch for its whole budget with records
                // sitting available.
                final long seen = watch.generation();
                // Re-read from the original cursor into a fresh list: readRange appends, and
                // asking again from `from` would duplicate what is already held.
                entries.clear();
                next = stateMachine.readRange(request.getFrom(), maxEntries, maxBytes,
                        committed, entries);
                if (entries.size() >= minEntries) {
                    break;
                }
                final long start = System.nanoTime();
                try {
                    watch.await(seen, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
                remaining -= System.nanoTime() - start;
            }
        }

        observer.onNext(ReadRangeReply.newBuilder()
                .setStatus(Status.OK)
                .setEpoch(stateMachine.currentEpoch())
                .addAllEntries(entries)
                .setNextPosition(next)
                .setHighestReadable(stateMachine.highestReadable(committed))
                .setMaxWritten(stateMachine.maxWritten())
                .setHoleAtNext(entries.isEmpty() && stateMachine.isHole(next))
                .build());
        observer.onCompleted();
    }


    @Override
    public void getState(StateRequest request, StreamObserver<StateReply> observer) {
        observer.onNext(StateReply.newBuilder()
                .setStatus(Status.OK)
                .setEpoch(stateMachine.minEpoch())
                .setMaxWritten(stateMachine.maxWritten())
                .setMaxContiguous(stateMachine.maxContiguous())
                .setCommitMark(stateMachine.commitMark())
                .setSealed(false)
                .setIsLeader(stateMachine.isLeader())
                .build());
        observer.onCompleted();
    }

    /**
     * Receives a commit mark pushed by the chain tail.
     *
     * <p>Deliberately not routed through ZooKeeper: the control-plane ensemble spans three
     * regions, so every write there is a cross-region quorum write, and at a few hundred marks a
     * second that would dominate the experiment. SkyLog's use of ZooKeeper for admin broadcast is
     * fine because that path is low-rate; this one is not.
     */
    @Override
    public void advanceMark(MarkUpdate update, StreamObserver<MarkAck> observer) {
        stateMachine.observeCommitMark(update.getMark());
        observer.onNext(MarkAck.newBuilder()
                .setObservedMark(stateMachine.commitMark())
                .build());
        observer.onCompleted();
    }
}
