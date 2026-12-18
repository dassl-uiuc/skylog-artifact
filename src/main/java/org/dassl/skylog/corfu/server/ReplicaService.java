package org.dassl.skylog.corfu.server;

import io.grpc.stub.StreamObserver;
import java.util.ArrayList;
import java.util.List;

import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.ReplicaFetchReply;
import org.dassl.skylog.corfu.proto.ReplicaFetchRequest;
import org.dassl.skylog.corfu.proto.ReplicaGrpc;
import org.dassl.skylog.corfu.proto.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The leader's side of follower-fetch replication.
 *
 * <p>Registered by every peer running {@link PrimaryBackupEngine}, though only the primary is
 * fetched from. Which peer is primary is a layout decision, and a server that refused to listen
 * would have to be restarted to take the role after a {@code move}.
 *
 * <p>The request's {@code from} offset is the acknowledgement. A follower asking for position 548
 * has said it holds everything below 548, so there is no separate ack message and no second round
 * trip -- the request for the next batch acknowledges the previous one. That is Kafka's design,
 * and it is what lets the leader learn follower progress without the followers having to report it.
 *
 * <p>Unlike {@link StorageService#readRange}, this is <b>not</b> bounded by what is readable. A
 * follower has to receive records before they are committed, because its receiving them is what
 * makes them committed; bounding this by the commit mark would deadlock the set.
 */
public class ReplicaService extends ReplicaGrpc.ReplicaImplBase {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReplicaService.class);

    private final PrimaryBackupEngine engine;

    public ReplicaService(PrimaryBackupEngine engine) {
        this.engine = engine;
    }

    @Override
    public void fetchReplica(ReplicaFetchRequest request,
                             StreamObserver<ReplicaFetchReply> observer) {
        try {
            // Record the acknowledgement first: this may be what lets a parked append publish,
            // and doing it before serving means a follower that is caught up still advances the
            // leader's view of it on every poll.
            engine.observeFollower(request.getPeerId(), request.getFrom());

            final int maxEntries = request.getMaxEntries() > 0 ? request.getMaxEntries() : 1000;
            final int maxBytes = request.getMaxBytes() > 0 ? request.getMaxBytes() : 8 * 1024 * 1024;

            List<Entry> entries = new ArrayList<>();
            long next = engine.readForReplication(request.getFrom(), maxEntries, maxBytes, entries);

            // Caught up: park until an append produces something, rather than answering empty and
            // being asked again immediately. The same purgatory the read path uses, and what keeps
            // the fetch round trip off the critical path -- the request is usually already waiting
            // when the record it wants arrives.
            if (entries.isEmpty() && request.getWaitMs() > 0) {
                final ReadableWatch watch = engine.storedWatch();
                long remaining = java.util.concurrent.TimeUnit.MILLISECONDS
                        .toNanos(request.getWaitMs());
                while (entries.isEmpty() && remaining > 0) {
                    final long seen = watch.generation();
                    next = engine.readForReplication(request.getFrom(), maxEntries, maxBytes,
                            entries);
                    if (!entries.isEmpty()) {
                        break;
                    }
                    final long start = System.nanoTime();
                    watch.await(seen, remaining);
                    remaining -= System.nanoTime() - start;
                }
            }

            observer.onNext(ReplicaFetchReply.newBuilder()
                    .setStatus(Status.OK)
                    .setEpoch(engine.currentEpoch())
                    .addAllEntries(entries)
                    .setNextPosition(next)
                    .build());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            observer.onNext(ReplicaFetchReply.newBuilder()
                    .setStatus(Status.ERR_IO)
                    .setNextPosition(request.getFrom())
                    .build());
        } catch (Exception e) {
            LOGGER.warn("replica fetch from {} at {} failed",
                    request.getPeerId(), request.getFrom(), e);
            observer.onNext(ReplicaFetchReply.newBuilder()
                    .setStatus(Status.ERR_IO)
                    .setNextPosition(request.getFrom())
                    .build());
        }
        observer.onCompleted();
    }
}
