package org.dassl.skylog.corfu.server;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.proto.MarkUpdate;
import io.grpc.stub.StreamObserver;
import org.dassl.skylog.corfu.proto.MarkAck;
import org.dassl.skylog.corfu.proto.StorageUnitGrpc;
import org.dassl.skylog.corfu.proto.StreamId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Publishes the chain tail's contiguous prefix upstream, so replicas that are <i>not</i> the tail
 * can still answer reads.
 *
 * <p>Without this a home-cloud reader can serve nothing under {@code committed} consistency: a
 * Corfu read is only complete at the chain tail, so an upstream replica has no way to know how far
 * it is allowed to expose. The mark converts that from "cannot read locally at all" into "reads
 * locally, with visibility lagging by one WAN one-way" -- the same trade Kafka's high-watermark
 * and SkyLog's own watermark stream make.
 *
 * <p>Cost is a fixed few hundred small RPCs a second regardless of record rate, so it does not
 * scale with the experiment.
 *
 * <p>Runs on every replica of the tail set but only sends while it is the Raft leader. Gating on
 * leadership rather than wiring leader-change callbacks means a leader change needs no
 * coordination: the new leader simply starts sending and the old one stops.
 */
public class MarkPublisher implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(MarkPublisher.class);

    private final StorageEngine stateMachine;
    private final StreamId streamKey;
    private final List<ManagedChannel> channels = new ArrayList<>();
    private final List<StorageUnitGrpc.StorageUnitStub> upstream = new ArrayList<>();

    private volatile boolean running = true;
    private Thread thread;
    private long lastPublished = Long.MIN_VALUE;

    public MarkPublisher(StorageEngine stateMachine, String streamId, int shardId,
                         List<PeerAddress> upstreamPeers) {
        this.stateMachine = stateMachine;
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
        for (PeerAddress peer : upstreamPeers) {
            ManagedChannel channel = ManagedChannelBuilder
                    .forAddress(peer.host(), peer.grpcPort())
                    .usePlaintext()
                    .build();
            channels.add(channel);
            upstream.add(StorageUnitGrpc.newStub(channel));
        }
    }

    public MarkPublisher start() {
        thread = new Thread(this::loop, "corfu-mark-publisher");
        thread.setDaemon(true);
        thread.start();
        LOGGER.info("publishing commit marks from {} to {} upstream replicas",
                stateMachine.setName(), upstream.size());
        return this;
    }

    private void loop() {
        final long interval = CorfuConfig.markIntervalMs();
        while (running) {
            try {
                Thread.sleep(interval);
                if (!stateMachine.isLeaderReady()) {
                    continue;
                }
                long mark = stateMachine.maxContiguous();
                if (mark <= lastPublished) {
                    continue;   // nothing new to say
                }
                MarkUpdate update = MarkUpdate.newBuilder()
                        .setId(streamKey)
                        .setEpoch(stateMachine.currentEpoch())
                        .setMark(mark)
                        .setSentAtMillis(System.currentTimeMillis())
                        .build();
                // Fire and forget, to every upstream replica at once.
                //
                // These calls cross the WAN. Sending them sequentially and waiting for each ack
                // made a publish cycle cost one round trip per replica -- three of them, ~174ms on
                // this deployment -- so the 5ms interval was fiction and the mark crawled. That
                // lands directly on home-cloud read visibility, which is the number `committed`
                // consistency exists to report.
                //
                // Waiting buys nothing: the mark is monotonic and idempotent, so a lost push is
                // corrected by the next one carrying a higher value.
                for (StorageUnitGrpc.StorageUnitStub stub : upstream) {
                    stub.withDeadlineAfter(2, TimeUnit.SECONDS).advanceMark(update, NOOP_ACK);
                }
                lastPublished = mark;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                LOGGER.warn("mark publisher loop error", e);
            }
        }
    }

    /** The ack carries the observed mark, which we have no use for. */
    private static final StreamObserver<MarkAck> NOOP_ACK = new StreamObserver<MarkAck>() {
        @Override
        public void onNext(MarkAck ack) {
        }

        @Override
        public void onError(Throwable t) {
            LOGGER.debug("mark push failed", t);
        }

        @Override
        public void onCompleted() {
        }
    };

    @Override
    public void close() {
        running = false;
        if (thread != null) {
            thread.interrupt();
        }
        channels.forEach(ManagedChannel::shutdownNow);
    }
}
