package org.dassl.skylog.corfu.server;

import java.util.List;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.ReplicaFetchReply;
import org.dassl.skylog.corfu.proto.ReplicaFetchRequest;
import org.dassl.skylog.corfu.proto.ReplicaGrpc;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.StreamId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A follower's replication loop: pulls records from the leader and applies them.
 *
 * <p>Runs on a backup, one thread per set, and it is the whole of replication on this side. The
 * leader never pushes -- it waits to be asked, which is what lets one slow follower fall behind
 * without stalling the leader or the followers beside it. Under the previous push design the
 * leader blocked on both backups, so the slowest one set the pace of every append.
 *
 * <p>The offset this asks from is the acknowledgement. Having written records up to 547, the
 * follower asks for 548, and the leader reads that as "this peer holds everything below 548" --
 * no separate ack message exists, because none is needed. That is Kafka's follower fetch.
 *
 * <p>Long-polls when caught up, which is what keeps the extra round trip pull implies off the
 * critical path: the fetch is usually already parked at the leader when the record it wants is
 * appended, so the record ships the moment it exists rather than on the next poll.
 */
final class ReplicaFetcher implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(ReplicaFetcher.class);

    private final String selfId;
    private final ManagedChannel channel;
    private final ReplicaGrpc.ReplicaBlockingStub stub;
    private final StreamId streamKey;
    private final PrimaryBackupEngine engine;
    private final Thread thread;

    private volatile boolean running = true;

    ReplicaFetcher(String streamId, int shardId, String selfId, PeerAddress leader,
                   PrimaryBackupEngine engine) {
        this.selfId = selfId;
        this.engine = engine;
        this.channel = ManagedChannelBuilder.forAddress(leader.host(), leader.grpcPort())
                .usePlaintext()
                .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                .build();
        this.stub = ReplicaGrpc.newBlockingStub(channel);
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
        this.thread = new Thread(this::loop, "corfu-replica-fetch-" + selfId);
        this.thread.setDaemon(true);
    }

    void start() {
        thread.start();
    }

    private void loop() {
        // Where this follower's log ends. Every fetch asks from here, and asking is the ack.
        long from = engine.replicationCursor();
        while (running) {
            try {
                ReplicaFetchRequest request = ReplicaFetchRequest.newBuilder()
                        .setId(streamKey)
                        .setPeerId(selfId)
                        .setFrom(from)
                        .setMaxEntries(CorfuConfig.replicaFetchMaxEntries())
                        .setMaxBytes(CorfuConfig.grpcMaxMessageBytes())
                        .setWaitMs(CorfuConfig.replicaFetchWaitMs())
                        .build();

                ReplicaFetchReply reply = stub
                        .withDeadlineAfter(CorfuConfig.replicaFetchWaitMs() + 10_000,
                                TimeUnit.MILLISECONDS)
                        .fetchReplica(request);

                if (reply.getStatus() != Status.OK) {
                    LOGGER.debug("replica fetch at {} returned {}", from, reply.getStatus());
                    Thread.sleep(10);
                    continue;
                }

                List<Entry> entries = reply.getEntriesList();
                if (entries.isEmpty()) {
                    continue;       // the leader long-polled and had nothing; ask again
                }
                engine.applyReplicated(entries);
                from = reply.getNextPosition();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                if (!running) {
                    return;
                }
                // Failure handling is out of scope here as it is for the other engines: this
                // retries rather than reconfiguring, so a leader that stays down stalls this
                // follower visibly instead of losing anything.
                LOGGER.debug("replica fetch at {} failed", from, e);
                try {
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Override
    public void close() {
        running = false;
        thread.interrupt();
        try {
            channel.shutdownNow();
        } catch (Exception e) {
            LOGGER.debug("replica fetch channel shutdown failed", e);
        }
    }
}
