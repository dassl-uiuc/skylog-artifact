package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.util.List;

/**
 * The durable record of which object holds which positions.
 *
 * <p>A batch object is self-describing -- its directory lists the positions inside it -- so this
 * index is not needed to find a record <i>within</i> an object. What it provides is the mapping
 * from a batch number to the object holding it, and it is what lets a restarted server answer
 * reads without listing and opening the whole bucket.
 *
 * <p><b>Committed before the append is acknowledged.</b> That ordering is the point, and it is the
 * one Inkless keeps: its brokers write offset-to-object metadata to Postgres before the produce
 * response goes back, so a broker restart can serve every acknowledged record. Acking first and
 * recording afterwards would leave a window in which a client has been told its record is durable
 * while nothing durable knows where to find it -- true of the payload, but not of the log.
 *
 * <p>One row per object, not per record. At a 250 ms batch window that is a few writes a second
 * per set, against thousands of appends -- which is what makes a synchronous database write
 * affordable on this path at all.
 */
public interface BatchIndex extends AutoCloseable {

    /** Where one batch object landed, and which positions it covers. */
    record BatchRecord(String setName, long epoch, long batchSeq, String objectKey,
                       long firstPosition, long lastPosition, int recordCount) {}

    /**
     * Records one batch, returning only once it is durable.
     *
     * <p>Called between the object PUT and the acknowledgement, so its latency is on the append
     * path -- deliberately, because that is where the comparator pays it too.
     */
    void record(BatchRecord batch) throws IOException;

    /**
     * Every batch this set has written at or after {@code fromEpoch}, in batch order.
     *
     * <p>Read at startup to rebuild the in-memory index. Ordered so the caller can replay it
     * without sorting, and scoped to one set because each set writes only its own rows.
     */
    List<BatchRecord> loadAll(String setName, long fromEpoch) throws IOException;

    @Override
    void close();
}
