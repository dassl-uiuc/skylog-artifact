package org.dassl.skylog.corfu.store;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A {@link BatchIndex} in memory, for tests and for runs that do not want a database.
 *
 * <p>Durable only for the life of the process, so a server using it cannot recover -- which is the
 * pre-existing behaviour and fine for a benchmark that starts from an empty bucket. It exists so
 * the engine can be exercised without provisioning Postgres, and so the cost of the real one is
 * measurable by difference.
 */
public final class InMemoryBatchIndex implements BatchIndex {

    private final List<BatchRecord> rows = new CopyOnWriteArrayList<>();
    private final AtomicLong writes = new AtomicLong();

    @Override
    public void record(BatchRecord batch) {
        rows.add(batch);
        writes.incrementAndGet();
    }

    @Override
    public List<BatchRecord> loadAll(String setName, long fromEpoch) {
        List<BatchRecord> out = new ArrayList<>();
        for (BatchRecord r : rows) {
            if (r.setName().equals(setName) && r.epoch() >= fromEpoch) {
                out.add(r);
            }
        }
        out.sort(Comparator.comparingLong(BatchRecord::epoch)
                .thenComparingLong(BatchRecord::batchSeq));
        return out;
    }

    /** How many rows were written; a test asserts the index is on the append path at all. */
    public long writeCount() {
        return writes.get();
    }

    @Override
    public void close() {
        rows.clear();
    }
}
