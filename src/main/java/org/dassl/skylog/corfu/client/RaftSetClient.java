package org.dassl.skylog.corfu.client;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

import org.apache.ratis.client.RaftClient;
import org.apache.ratis.protocol.Message;
import org.apache.ratis.protocol.RaftClientReply;
import org.dassl.skylog.corfu.RejectMarker;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.RaftCommand;
import org.dassl.skylog.corfu.proto.SealCommand;
import org.dassl.skylog.corfu.proto.SealResult;
import org.dassl.skylog.corfu.proto.Status;

/**
 * A {@link SetClient} over a Ratis group: the replica set is a Raft group, and one
 * {@code RaftClient.async().send} covers the whole set.
 *
 * <p>Appends and seals both ride the replicated log, which is what keeps them in a single order --
 * a seal is a log command, not a side-channel RPC, so the marks it reports are final.
 *
 * <p>Two Ratis behaviours are absorbed here rather than leaking to callers, which is the point of
 * the class -- neither has an analogue in an engine that answers over gRPC:
 *
 * <ul>
 *   <li>A rejection is <i>thrown</i>, not returned, so {@link RejectMarker} pulls the status back
 *       out of the exception message the state machine encoded it into.
 *   <li>The reply body is a serialized proto inside a {@code RaftClientReply}, which the caller
 *       should not have to know how to unwrap.
 * </ul>
 */
final class RaftSetClient implements SetClient {

    private final RaftClient client;

    RaftSetClient(String streamId, int shardId, ReplicaSet set) {
        this.client = RaftGroups.newClient(streamId, shardId, set);
    }

    @Override
    public CompletableFuture<AppendResult> append(Entry entry) {
        Message message = Message.valueOf(
                org.apache.ratis.thirdparty.com.google.protobuf.ByteString
                        .copyFrom(RaftCommand.newBuilder().setAppend(entry)
                                .build().toByteArray()));
        return client.async().send(message).handle((reply, error) -> {
            if (error != null) {
                // Ratis throws a rejection rather than returning a failed reply, so a sealed
                // epoch arrives here and not in classify(). Mapping it back is what keeps a
                // reconfiguration a stall instead of a dropped record.
                Status rejected = RejectMarker.statusFrom(error);
                if (rejected != null) {
                    return AppendResult.newBuilder().setStatus(rejected)
                            .setPosition(entry.getPosition()).build();
                }
                throw new CompletionException(error);
            }
            return classify(reply, entry);
        });
    }

    @Override
    public CompletableFuture<SealResult> seal(long newEpoch) {
        Message command = Message.valueOf(
                org.apache.ratis.thirdparty.com.google.protobuf.ByteString.copyFrom(
                        RaftCommand.newBuilder()
                                .setSeal(SealCommand.newBuilder().setNewEpoch(newEpoch))
                                .build().toByteArray()));
        return client.async().send(command).thenApply(RaftSetClient::sealResultOf);
    }

    private static SealResult sealResultOf(RaftClientReply reply) {
        try {
            return SealResult.parseFrom(reply.getMessage().getContent().toByteArray());
        } catch (Exception e) {
            throw new IllegalStateException("undecodable seal reply", e);
        }
    }

    /**
     * Turns a Raft reply into the set's answer. Kept here rather than in the appender because it
     * is entirely about Ratis's reply shape; the appender's own logic starts from the
     * {@link Status}.
     */
    private AppendResult classify(RaftClientReply reply, Entry entry) {
        if (!reply.isSuccess()) {
            // The leader rejected before proposing -- currently only for a stale epoch.
            String detail = reply.getException() == null ? "" : String.valueOf(reply.getException());
            Status status = detail.contains(Status.ERR_SEALED.name())
                    ? Status.ERR_SEALED : Status.ERR_IO;
            return AppendResult.newBuilder().setStatus(status)
                    .setPosition(entry.getPosition()).build();
        }
        final AppendResult result;
        try {
            result = AppendResult.parseFrom(reply.getMessage().getContent().toByteArray());
        } catch (Exception e) {
            return AppendResult.newBuilder().setStatus(Status.ERR_IO)
                    .setPosition(entry.getPosition()).build();
        }
        // Our own earlier attempt landing twice is a success, not a collision. Ratis's retry
        // cache normally prevents this, but a client-level retry can still produce it.
        if (result.getStatus() == Status.ERR_OVERWRITTEN
                && entry.getWriterId().equals(result.getExistingWriterId())
                && entry.getWriterSeq() == result.getExistingWriterSeq()) {
            return result.toBuilder().setStatus(Status.OK).build();
        }
        return result;
    }

    @Override
    public void close() {
        try {
            client.close();
        } catch (Exception e) {
            // Nothing useful to do; the caller is discarding this client either way.
        }
    }
}
