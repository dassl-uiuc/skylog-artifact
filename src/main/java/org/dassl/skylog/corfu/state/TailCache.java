package org.dassl.skylog.corfu.state;

import org.dassl.skylog.corfu.proto.Entry;

/**
 * A fixed ring of the most recently applied entries, indexed by {@code position & mask}.
 *
 * <p>Every read in the benchmark is a tailing read, so in the steady state this serves all of
 * them and the Raft log is never touched. It is the analogue of the page cache that Kafka gets
 * from the operating system; without it, read numbers would be measuring Ratis's log-segment
 * access path instead of the protocol.
 *
 * <p>A reader that falls further behind than the ring is still correct -- it just falls back to
 * {@code RaftLog.get} and pays for it.
 *
 * <p>Memory is roughly capacity times record size (16384 entries at 4 KB is ~64 MB), so capacity
 * is configurable via {@code corfu.tail.cache.entries}.
 *
 * <p>Writes come only from the serial apply thread; reads come from gRPC handler threads. The
 * slot array is volatile-free but each slot holds an immutable {@link Entry} whose position is
 * re-checked on read, so a torn read can only produce a miss, never a wrong entry.
 */
public final class TailCache {

    private final Entry[] slots;
    private final int mask;

    public TailCache(int capacity) {
        int rounded = Integer.highestOneBit(Math.max(capacity, 2));
        if (rounded < capacity) {
            rounded <<= 1;   // round up to a power of two
        }
        this.slots = new Entry[rounded];
        this.mask = rounded - 1;
    }

    public void put(Entry entry) {
        slots[(int) (entry.getPosition() & mask)] = entry;
    }

    /**
     * @return the entry at this position, or null if it was never cached or has been evicted.
     *         The position check is what makes eviction safe: a stale occupant of the slot
     *         belongs to a different position and is rejected.
     */
    public Entry get(long position) {
        Entry candidate = slots[(int) (position & mask)];
        return candidate != null && candidate.getPosition() == position ? candidate : null;
    }

    public int capacity() {
        return slots.length;
    }
}
