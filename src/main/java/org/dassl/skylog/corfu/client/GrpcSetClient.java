package org.dassl.skylog.corfu.client;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.proto.AppendBatchRequest;
import org.dassl.skylog.corfu.proto.AppendBatchResult;
import org.dassl.skylog.corfu.proto.AppendRequest;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.AppendUnitGrpc;
import org.dassl.skylog.corfu.proto.SealRequest;
import org.dassl.skylog.corfu.proto.SealResult;
import org.dassl.skylog.corfu.proto.StreamId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A {@link SetClient} over plain gRPC, for a set that answers writes on one server.
 *
 * <p>Used by two engines. Under the object engine that server is the set -- one server fronting
 * one bucket, nothing to replicate. Under the primary-backup engine it is the set's primary, which
 * fans out to its backups itself. Either way the client addresses one endpoint and the set's
 * internal shape stays behind it, which is the point: replication is the set's business, not the
 * appender's.
 *
 * <p>Markedly simpler than its Ratis counterpart, because the things {@code RaftSetClient} exists
 * to absorb have no analogue here. A refusal arrives as a {@code Status} inside the reply rather
 * than as a thrown exception, so there is nothing to decode; the reply is the answer rather than
 * a wrapper around it; and a channel is not retired by its own retry policy, so nothing has to be
 * rebuilt after one.
 *
 * <p>There is no leader to find in either case: the writable server is fixed by the layout rather
 * than elected.
 */
final class GrpcSetClient implements SetClient {

    private static final Logger LOGGER = LoggerFactory.getLogger(GrpcSetClient.class);

    private final ManagedChannel channel;
    private final AppendUnitGrpc.AppendUnitFutureStub stub;
    private final StreamId streamKey;

    GrpcSetClient(String streamId, int shardId, ReplicaSet set) {
        if (set.peers().isEmpty()) {
            throw new IllegalArgumentException("set " + set.name() + " names no peers");
        }
        // The set's one writable server. Under the object engine that is its only peer; under
        // primary-backup it is the primary, and the backups are not addressed from here at all --
        // the primary replicates to them, which is what keeps this client identical for both.
        PeerAddress peer = set.peers().get(0);
        this.channel = ManagedChannelBuilder.forAddress(peer.host(), peer.grpcPort())
                .usePlaintext()
                .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                .build();
        this.stub = AppendUnitGrpc.newFutureStub(channel);
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
    }

    @Override
    public CompletableFuture<AppendResult> append(org.dassl.skylog.corfu.proto.Entry entry) {
        AppendRequest request = AppendRequest.newBuilder()
                .setId(streamKey)
                .setEntry(entry)
                .build();
        // Per call, never on the cached stub: a gRPC deadline is absolute, so setting one once at
        // construction would expire the stub itself a fixed time after the client started and
        // fail every append after that.
        return GrpcFutures.toCompletable(
                stub.withDeadlineAfter(CorfuConfig.appendDeadlineMs(), TimeUnit.MILLISECONDS)
                        .append(request));
    }

    @Override
    public CompletableFuture<java.util.List<AppendResult>> appendAll(
            java.util.List<org.dassl.skylog.corfu.proto.Entry> entries) {
        AppendBatchRequest request = AppendBatchRequest.newBuilder()
                .setId(streamKey)
                .addAllEntries(entries)
                .build();
        return GrpcFutures.toCompletable(
                stub.withDeadlineAfter(CorfuConfig.appendDeadlineMs(), TimeUnit.MILLISECONDS)
                        .appendBatch(request))
                .thenApply(AppendBatchResult::getResultsList);
    }

    @Override
    public CompletableFuture<SealResult> seal(long newEpoch) {
        SealRequest request = SealRequest.newBuilder()
                .setId(streamKey)
                .setNewEpoch(newEpoch)
                .build();
        // Longer than an append's: a seal drains every in-flight upload before it answers, which
        // is the whole reason its mark is final.
        return GrpcFutures.toCompletable(
                stub.withDeadlineAfter(CorfuConfig.sealDrainMs() + 5_000, TimeUnit.MILLISECONDS)
                        .seal(request));
    }

    @Override
    public void close() {
        try {
            channel.shutdownNow();
        } catch (Exception e) {
            LOGGER.debug("channel shutdown failed", e);
        }
    }
}
