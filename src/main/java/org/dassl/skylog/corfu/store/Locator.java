package org.dassl.skylog.corfu.store;

/**
 * Packs "which object, and where in it" into the single {@code long} {@code PositionIndex} stores.
 *
 * <p>That slot has always held an opaque locator -- under Raft it was a log index -- so pointing it
 * at an object instead needs no change to the index, its write-once check, its contiguous prefix,
 * or its test. It only needs the pair to fit in 63 usable bits.
 *
 * <p>Split 40/23. Forty bits of batch number is 10^12 objects, which at one object every 10 ms is
 * some three hundred years; twenty-three bits is 8.4M records in a single batch, against a few
 * hundred actually observed. Neither is a limit anything will reach, and both leave the sign bit
 * clear so a packed locator can never collide with the negative sentinels the index uses for
 * "absent" and "reserved".
 */
public final class Locator {

    private Locator() {}

    private static final int RECORD_BITS = 23;

    /** Largest batch number a locator can carry: ~10^12, three centuries at one per 10 ms. */
    public static final long MAX_BATCH = (1L << 40) - 1;

    /** Largest record index within one batch: 8.4M, against a few hundred actually seen. */
    public static final int MAX_RECORD = (1 << RECORD_BITS) - 1;

    private static final long RECORD_MASK = (1L << RECORD_BITS) - 1;

    /**
     * @param batchSeq which batch object, counted from zero within a set
     * @param recordIndex which record inside that batch's directory
     */
    public static long of(long batchSeq, int recordIndex) {
        if (batchSeq < 0 || batchSeq > MAX_BATCH) {
            throw new IllegalArgumentException("batch " + batchSeq + " outside 0.." + MAX_BATCH);
        }
        if (recordIndex < 0 || recordIndex > MAX_RECORD) {
            throw new IllegalArgumentException(
                    "record " + recordIndex + " outside 0.." + MAX_RECORD);
        }
        return (batchSeq << RECORD_BITS) | recordIndex;
    }

    public static long batchSeq(long locator) {
        requireStored(locator);
        return locator >>> RECORD_BITS;
    }

    public static int recordIndex(long locator) {
        requireStored(locator);
        return (int) (locator & RECORD_MASK);
    }

    private static void requireStored(long locator) {
        if (locator < 0) {
            throw new IllegalArgumentException(
                    "not a stored locator: " + locator + " (absent or still reserved)");
        }
    }
}
