package org.dassl.skylog.corfu.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.dassl.skylog.SkyLogConsumerRecord;
import org.dassl.skylog.client.ClientReader;
import org.dassl.skylog.corfu.CorfuConfig;
import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.LayoutSource;
import org.dassl.skylog.corfu.layout.PeerAddress;
import org.dassl.skylog.corfu.layout.ReplicaSet;
import org.dassl.skylog.corfu.proto.Consistency;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.ReadRangeReply;
import org.dassl.skylog.corfu.proto.ReadRangeRequest;
import org.dassl.skylog.corfu.proto.Status;
import org.dassl.skylog.corfu.proto.StorageUnitGrpc;
import org.dassl.skylog.corfu.proto.StreamId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * The Corfu read path.
 *
 * <p>Which replica this talks to is the interesting part. A Corfu read is only complete at the
 * chain tail, which in this deployment is always the mirror cloud -- so a home-cloud reader
 * cannot simply read locally without qualification:
 *
 * <ul>
 *   <li>{@code committed} (default) reads the local set but is bounded by the commit mark the
 *       tail publishes, so visibility lags by one WAN one-way while read latency stays local.</li>
 *   <li>{@code tail} reads the mirror set across the WAN. Paper-exact, and the number that shows
 *       Corfu cannot serve local reads in both clouds.</li>
 *   <li>{@code local} ignores the mark; an ablation only.</li>
 * </ul>
 *
 * <p>A reader on the mirror set needs none of this: its local set <i>is</i> the chain tail.
 */
public class CorfuReader implements ClientReader {

    private static final Logger LOGGER = LoggerFactory.getLogger(CorfuReader.class);

    private final String streamId;
    private final int shardId;
    private final StreamId streamKey;
    private final LayoutSource layouts;
    private final String cloud;
    private final CorfuConfig.ReadConsistency consistency;

    private volatile Target target;
    /** Created lazily: only needed if this reader has to fill a hole. */
    private SetClient homeClient;

    private long cursor;
    private long holeFirstSeenAt;
    private long totalRecords;
    private long totalBatches;
    private long holesFilled;
    private long epochRefreshes;

    public CorfuReader(String streamId, int shardId, LayoutSource layouts,
                       String cloud, long startOffset) {
        this.streamId = streamId;
        this.shardId = shardId;
        this.streamKey = StreamId.newBuilder().setStream(streamId).setShard(shardId).build();
        this.layouts = layouts;
        this.cloud = cloud;
        this.consistency = CorfuConfig.readConsistency();
        this.target = new Target(layouts.current(), cloud, consistency);
        this.cursor = Math.max(startOffset, target.startPosition);
        LOGGER.info("Corfu reader on {} reading {} from position {} ({} consistency)",
                cloud, target.setName, cursor, consistency);
    }

    @Override
    public Iterable<SkyLogConsumerRecord> read(int limit, int _offset) {
        final Target bound = target;
        ReadRangeRequest request = ReadRangeRequest.newBuilder()
                .setId(streamKey)
                .setEpoch(bound.epoch)
                .setFrom(cursor)
                // The caller's limit, capped by the configured ceiling: the ablation that pins a
                // fetch to one record has to override what SkyLogConsumer asks for, and it asks
                // for 1000.
                .setMaxEntries(Math.min(limit > 0 ? limit : 1000, CorfuConfig.readMaxEntries()))
                .setMaxBytes(CorfuConfig.maxReadBytes())
                .setWaitMs(CorfuConfig.pollTimeoutMs())
                .setMinEntries(CorfuConfig.readMinEntries())
                .setConsistency(consistency == CorfuConfig.ReadConsistency.LOCAL
                        ? Consistency.LOCAL : Consistency.COMMITTED)
                .build();

        final ReadRangeReply reply;
        try {
            reply = bound.storage.readRange(request);
        } catch (Exception e) {
            // A replica we can no longer reach may simply have been reconfigured away.
            LOGGER.warn("read at {} failed; re-reading layout", cursor, e);
            retarget(layouts.refresh(), bound);
            return Collections.emptyList();
        }

        if (reply.getStatus() == Status.ERR_WRONG_EPOCH) {
            // Deliberately does not move the cursor: nothing was read.
            retarget(layouts.refresh(), bound);
            return Collections.emptyList();
        }
        if (reply.getStatus() == Status.ERR_NOT_IN_SET) {
            LOGGER.error("position {} predates set {}; it must be read from a set that holds it",
                    cursor, bound.setName);
            return Collections.emptyList();
        }
        if (reply.getStatus() != Status.OK) {
            LOGGER.warn("read at {} returned {}", cursor, reply.getStatus());
            return Collections.emptyList();
        }

        totalBatches++;
        List<SkyLogConsumerRecord> out = new ArrayList<>(reply.getEntriesCount());
        for (Entry entry : reply.getEntriesList()) {
            // A junk entry surfaces as a null payload, which is the repo's existing convention
            // for "suppressed": SkyLogConsumer already counts those separately and skips them,
            // keeping them out of the end-to-end timestamp parse.
            byte[] payload = entry.getJunk() ? null : entry.getPayload().toByteArray();
            out.add(SkyLogConsumerRecord.of(streamId, shardId, entry.getPosition(), payload));
            totalRecords++;
        }
        cursor = reply.getNextPosition();

        if (out.isEmpty() && reply.getHoleAtNext()) {
            maybeFillHole();
        } else {
            holeFirstSeenAt = 0;
        }
        return out;
    }

    /**
     * Re-points at whichever replica now serves this reader.
     *
     * <p>A {@code move} swaps the home and mirror roles, so under {@code tail} consistency the
     * replica to read from can land in a different cloud entirely.
     */
    private synchronized void retarget(Layout layout, Target stale) {
        if (target != stale) {
            return;   // another read already retargeted
        }
        if (layout.epoch() <= stale.epoch) {
            return;   // no new layout yet; the next read will try again
        }
        epochRefreshes++;
        LOGGER.info("reader retargeting from epoch {} to {}", stale.epoch, layout.epoch());
        target = new Target(layout, cloud, consistency);
        stale.close();
    }

    /**
     * A position below the readable watermark that never arrives is a hole -- a client took the
     * position and died, or was sealed out mid-append. Corfu's answer is to write junk there so
     * the log can move on. Waiting first avoids racing a merely-slow writer; if the real write
     * lands first, write-once resolves it and our fill loses harmlessly.
     */
    private void maybeFillHole() {
        long now = System.currentTimeMillis();
        if (holeFirstSeenAt == 0) {
            holeFirstSeenAt = now;
            return;
        }
        if (now - holeFirstSeenAt < CorfuConfig.holeFillTimeoutMs()) {
            return;
        }
        try {
            Layout layout = layouts.current();
            if (homeClient == null) {
                homeClient = SetClients.newClient(streamId, shardId, layout.home(), layout);
            }
            Entry junk = Entry.newBuilder()
                    .setPosition(cursor)
                    .setEpoch(layout.epoch())
                    .setPayload(ByteString.EMPTY)
                    .setWriterId("filler")
                    .setJunk(true)
                    .build();
            homeClient.append(junk).join();
            holesFilled++;
            LOGGER.info("filled hole at position {}", cursor);
        } catch (Exception e) {
            LOGGER.warn("hole fill at {} failed", cursor, e);
        }
        holeFirstSeenAt = 0;
    }

    @Override
    public void printStat() {
        System.out.printf(
                "Corfu reader: records=%d batches=%d holesFilled=%d epochRefreshes=%d next=%d%n",
                totalRecords, totalBatches, holesFilled, epochRefreshes, cursor);
    }

    @Override
    public void close() {
        if (homeClient != null) {
            try {
                homeClient.close();
            } catch (Exception e) {
                LOGGER.debug("raft client close failed", e);
            }
        }
        target.close();
    }

    /** The replica this reader is bound to at one epoch, replaced as a unit. */
    private static final class Target {
        final long epoch;
        final String setName;
        final long startPosition;
        final ManagedChannel channel;
        final StorageUnitGrpc.StorageUnitBlockingStub storage;

        Target(Layout layout, String cloud, CorfuConfig.ReadConsistency consistency) {
            ReplicaSet set = consistency == CorfuConfig.ReadConsistency.TAIL
                    ? layout.chainTail()
                    : layout.setForCloud(cloud);
            this.epoch = layout.epoch();
            this.setName = set.name();
            this.startPosition = set.startPosition();
            // Any replica is safe to read: Ratis applies only committed entries to a follower's
            // state machine, so an entry visible there is committed within the set.
            PeerAddress peer = set.peers().get(0);
            this.channel = ManagedChannelBuilder.forAddress(peer.host(), peer.grpcPort())
                    .usePlaintext()
                    .maxInboundMessageSize(CorfuConfig.grpcMaxMessageBytes())
                    .build();
            this.storage = StorageUnitGrpc.newBlockingStub(channel);
        }

        void close() {
            channel.shutdownNow();
        }
    }
}
