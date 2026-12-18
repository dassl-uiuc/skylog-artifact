package org.dassl.skylog.corfu.state;

import java.util.Arrays;

/**
 * Maps a Corfu log position to the Raft log index that holds it.
 *
 * <p>This is what makes "the Raft log is the Corfu log" workable. Positions are dense and
 * assigned by the sequencer; Raft indices are dense too but offset from them and interleaved
 * with Raft's own metadata entries, so the two cannot be computed from one another.
 *
 * <p>A flat {@code long[]} keyed by {@code position - origin} rather than a map: positions are
 * dense by construction, so this is O(1) with no boxing and no hashing, and costs 8 bytes per
 * position (8 MB per million). It is rebuilt for free when Ratis replays the log on restart.
 *
 * <p>It also tracks the gap-free prefix, since it already knows exactly which positions are
 * present and can advance the prefix as part of the same {@code put}. That bound is what readers
 * are limited to: positions come from the sequencer to concurrent clients, so they arrive out of
 * order and {@code maxWritten} runs ahead of what is safe to expose by roughly the write
 * concurrency. Handing out a position while an earlier one is still in flight would let a consumer
 * checkpoint past a record it never saw.
 *
 * <p>Not thread-safe; written only from the serial apply path. Readers of {@link #raftIndex}
 * on other threads are safe in practice because entries are written once and never mutated, but
 * callers must confirm presence via a value returned from the apply thread or via the tail cache.
 */
public final class PositionIndex {

    /** Slot value for a position that has never been written. */
    public static final long ABSENT = -1L;

    /**
     * Slot value for a position claimed by a writer whose bytes are not durable yet.
     *
     * <p>Only the object-storage engine produces these. It has to claim a position before the PUT
     * -- so a second writer to the same position is refused straight away -- but must not make it
     * readable until the PUT returns, because a seal landing in between would otherwise report a
     * high-water mark covering records that were never stored. Under Raft the two happen together,
     * since Ratis only applies an entry that is already committed.
     */
    public static final long PENDING = -2L;

    private final long origin;   // position stored in slot 0
    private long[] raftIndexBySlot;
    private long maxWritten;
    private long contiguous;
    private long count;

    public PositionIndex(long startPosition) {
        this(startPosition, 1 << 16);
    }

    public PositionIndex(long startPosition, int initialCapacity) {
        this.origin = startPosition;
        this.raftIndexBySlot = new long[Math.max(initialCapacity, 16)];
        Arrays.fill(raftIndexBySlot, ABSENT);
        this.maxWritten = startPosition - 1;
        this.contiguous = startPosition - 1;
        this.count = 0;
    }

    /**
     * Whether {@code position} is spoken for -- stored <i>or</i> reserved.
     *
     * <p>This is the write-once question, and a reservation counts: two writers must not both be
     * told they won. It is deliberately <b>not</b> the question of what a reader may see; use
     * {@link #isCommitted} for that.
     */
    public boolean contains(long position) {
        return raftIndex(position) != ABSENT;
    }

    /**
     * Whether {@code position} is stored and durable, which is the only thing a reader may see.
     *
     * <p>The distinction from {@link #contains} is load-bearing in both directions. Advancing the
     * contiguous prefix over a merely reserved position would expose a record whose bytes are
     * still in flight; conversely, treating a reserved position as a hole would let a reader fill
     * it, and the real write would then lose its own write-once race -- dropping a record the
     * client had already been told was accepted.
     */
    public boolean isCommitted(long position) {
        return raftIndex(position) >= 0;
    }

    /** @return the Raft index holding this position, or {@link #ABSENT}. */
    public long raftIndex(long position) {
        long slot = position - origin;
        if (slot < 0 || slot >= raftIndexBySlot.length) {
            return ABSENT;
        }
        return raftIndexBySlot[(int) slot];
    }

    /**
     * Records where a position landed, in one step.
     *
     * <p>The right call when the bytes are already durable by the time the index hears about them,
     * which is what Ratis guarantees: apply runs only for committed entries.
     *
     * @return false if the position was already taken -- the caller must treat that as a
     *         write-once violation and reject, never overwrite
     */
    public boolean put(long position, long locator) {
        if (locator < 0) {
            throw new IllegalArgumentException("locator " + locator + " collides with a sentinel");
        }
        if (!claim(position, locator)) {
            return false;
        }
        publish(position);
        return true;
    }

    /**
     * Claims a position without making it readable, for a writer whose bytes are not stored yet.
     *
     * <p>Pair with {@link #commit}. Until then the position is taken as far as write-once is
     * concerned and invisible as far as readers are concerned, which is exactly the state a record
     * sitting in a batch waiting to be uploaded is in.
     *
     * @return false if the position was already taken or reserved
     */
    public boolean reserve(long position) {
        return claim(position, PENDING);
    }

    /**
     * Fills in where a reserved position landed and makes it readable.
     *
     * @throws IllegalStateException if the position was not reserved, which would mean a batch
     *         completed against an index that never claimed it
     */
    public void commit(long position, long locator) {
        if (locator < 0) {
            throw new IllegalArgumentException("locator " + locator + " collides with a sentinel");
        }
        long slot = position - origin;
        if (slot < 0 || slot >= raftIndexBySlot.length
                || raftIndexBySlot[(int) slot] != PENDING) {
            throw new IllegalStateException("position " + position + " was not reserved");
        }
        raftIndexBySlot[(int) slot] = locator;
        publish(position);
    }

    private boolean claim(long position, long value) {
        long slot = position - origin;
        if (slot < 0) {
            throw new IllegalArgumentException(
                    "position " + position + " precedes this replica's start " + origin);
        }
        ensureCapacity(slot);
        if (raftIndexBySlot[(int) slot] != ABSENT) {
            return false;
        }
        raftIndexBySlot[(int) slot] = value;
        // Advanced on the claim, deliberately, not on the publish. maxWritten answers "what must
        // never be handed out again", and a seal turns it into the position the next epoch's
        // sequencer starts from. A position that is reserved but not yet stored still has a writer
        // that may complete, so reissuing it could put two values at one position -- the one thing
        // write-once exists to prevent. Counting it costs at worst a hole.
        if (position > maxWritten) {
            maxWritten = position;
        }
        return true;
    }

    /** Makes a stored position readable, walking the contiguous prefix forward over it. */
    private void publish(long position) {
        count++;
        // Amortized O(1): each iteration advances the prefix permanently, so the total work across
        // N positions is N. A dedicated bitmap for this would only duplicate what is already here.
        //
        // isCommitted, not contains: the prefix must stop at a position that is merely reserved,
        // or a reader would be shown a record whose bytes have not been stored yet.
        while (isCommitted(contiguous + 1)) {
            contiguous++;
        }
    }

    /** Highest position ever stored here, or startPosition-1 if none. */
    public long maxWritten() {
        return maxWritten;
    }

    /**
     * Highest position with no gap at or below it -- the furthest a reader may be advanced.
     *
     * <p>Stalls at a hole, which is the point: nothing past a gap may be exposed, because the
     * missing position may still arrive. Getting past a permanently abandoned one is the reader's
     * hole fill, not this.
     */
    public long contiguous() {
        return contiguous;
    }

    /** Number of positions actually present, which is below maxWritten when there are holes. */
    public long count() {
        return count;
    }

    private void ensureCapacity(long slot) {
        if (slot < raftIndexBySlot.length) {
            return;
        }
        long target = raftIndexBySlot.length;
        while (target <= slot) {
            target <<= 1;
        }
        if (target > Integer.MAX_VALUE - 8) {
            throw new IllegalStateException("position index too large: " + target);
        }
        int oldLength = raftIndexBySlot.length;
        raftIndexBySlot = Arrays.copyOf(raftIndexBySlot, (int) target);
        Arrays.fill(raftIndexBySlot, oldLength, raftIndexBySlot.length, ABSENT);
    }
}
