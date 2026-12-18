package org.dassl.skylog.corfu;

import org.dassl.skylog.corfu.state.PositionIndex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The index decides two things that bound correctness: which position won (write-once) and how far
 * a reader may be advanced (the gap-free prefix). A bug in the first loses a record; a bug in the
 * second either hides committed records from consumers or exposes records behind a gap.
 */
class PositionIndexTest {

    @Test
    void emptyIndexReportsNothingBeforeItsStart() {
        assertEquals(-1, new PositionIndex(0).contiguous());
        assertEquals(-1, new PositionIndex(0).maxWritten());
        // A set that joined mid-log via dup must not report the positions predating it as missing.
        assertEquals(99, new PositionIndex(100).contiguous());
        assertEquals(99, new PositionIndex(100).maxWritten());
    }

    @Test
    void inOrderAppendsAdvanceThePrefixEveryTime() {
        PositionIndex index = new PositionIndex(0);
        for (int i = 0; i < 1000; i++) {
            assertTrue(index.put(i, 500 + i));
            assertEquals(i, index.contiguous());
            assertEquals(i, index.maxWritten());
        }
        assertEquals(1000, index.count());
    }

    @Test
    void prefixStopsAtAHoleAndResumesWhenItIsFilled() {
        PositionIndex index = new PositionIndex(0);
        index.put(0, 10);
        index.put(1, 11);
        // 2 is missing: nothing past it may be exposed however much arrives.
        for (long p = 3; p <= 10; p++) {
            index.put(p, 100 + p);
            assertEquals(1, index.contiguous(), "prefix must not advance past a gap");
        }
        assertEquals(10, index.maxWritten(), "maxWritten runs ahead, as it should");

        index.put(2, 12);
        assertEquals(10, index.contiguous(), "filling the gap releases the whole run behind it");
    }

    @Test
    void outOfOrderArrivalConvergesOnTheSameAnswer() {
        // Concurrent clients hold adjacent positions, so arrival order is arbitrary.
        List<Long> positions = new ArrayList<>();
        for (long p = 0; p < 500; p++) {
            positions.add(p);
        }
        Collections.shuffle(positions, new Random(42));

        PositionIndex index = new PositionIndex(0);
        for (long p : positions) {
            index.put(p, 1000 + p);
        }
        assertEquals(499, index.contiguous());
        assertEquals(499, index.maxWritten());
    }

    @Test
    void aTakenPositionIsRefusedAndTheWinnerIsUntouched() {
        PositionIndex index = new PositionIndex(0);
        assertTrue(index.put(7, 70));
        assertFalse(index.put(7, 99), "write-once: the second writer must lose");
        assertEquals(70, index.raftIndex(7), "the winner's entry must not be overwritten");
        assertEquals(1, index.count(), "a refused put must not be counted");
    }

    @Test
    void absentPositionsAreReportedAsAbsent() {
        PositionIndex index = new PositionIndex(0);
        index.put(5, 50);
        assertEquals(PositionIndex.ABSENT, index.raftIndex(3), "a hole");
        assertEquals(PositionIndex.ABSENT, index.raftIndex(9999), "past the end");
        assertFalse(index.contains(3));
        assertTrue(index.contains(5));
    }

    @Test
    void growsBeyondItsInitialCapacity() {
        PositionIndex index = new PositionIndex(0, 16);
        for (int i = 0; i < 5000; i++) {
            assertTrue(index.put(i, i));
        }
        assertEquals(4999, index.contiguous());
        assertEquals(2500, index.raftIndex(2500), "entries must survive the array growth");
    }

    @Test
    void aPositionBeforeTheStartIsRejected() {
        PositionIndex index = new PositionIndex(100);
        assertThrows(IllegalArgumentException.class, () -> index.put(99, 1),
                "positions predating a duplicated set belong to a set that holds them");
    }

    // ---- reserve / commit ---------------------------------------------------------------------
    //
    // The object-storage engine claims a position when it accepts a record and only publishes it
    // once the batch holding it has been written. Everything below is about the window between
    // those two moments, which is where a reader could be shown something that is not stored yet.

    @Test
    void aReservedPositionIsTakenButNotYetReadable() {
        PositionIndex index = new PositionIndex(0);
        assertTrue(index.reserve(5));

        assertTrue(index.contains(5), "a reservation must win the write-once race");
        assertFalse(index.isCommitted(5), "but it is not stored, so it is not readable");
        assertFalse(index.reserve(5), "a second writer must be refused");
        assertFalse(index.put(5, 99), "including one that arrives with bytes in hand");
    }

    @Test
    void theContiguousPrefixStopsAtAReservation() {
        PositionIndex index = new PositionIndex(0);
        index.put(0, 10);
        index.reserve(1);       // in flight
        index.put(2, 12);

        assertEquals(0, index.contiguous(),
                "the prefix must not advance over a position whose bytes are still in flight");

        index.commit(1, 11);
        assertEquals(2, index.contiguous(), "committing it releases the whole run");
    }

    /**
     * maxWritten is what a seal turns into the next epoch's starting position, so it has to cover
     * anything a writer might still complete -- otherwise that position could be handed out twice.
     */
    @Test
    void maxWrittenCoversReservationsSoASealCannotReissueThem() {
        PositionIndex index = new PositionIndex(0);
        index.put(0, 10);
        index.reserve(7);

        assertEquals(7, index.maxWritten(),
                "a reserved position must not be reissued by the next epoch's sequencer");
        assertEquals(0, index.contiguous(), "yet it is still not readable");
    }

    @Test
    void committingWhatWasNeverReservedIsRefused() {
        PositionIndex index = new PositionIndex(0);
        assertThrows(IllegalStateException.class, () -> index.commit(3, 1),
                "a batch completing against a position nobody claimed means the two disagree");

        index.put(4, 1);
        assertThrows(IllegalStateException.class, () -> index.commit(4, 2),
                "and an already-stored position must never be overwritten");
    }

    @Test
    void aLocatorMayNotCollideWithASentinel() {
        PositionIndex index = new PositionIndex(0);
        assertThrows(IllegalArgumentException.class, () -> index.put(0, -1));
        index.reserve(1);
        assertThrows(IllegalArgumentException.class, () -> index.commit(1, -2));
    }

    @Test
    void reservationsResolveOutOfOrder() {
        PositionIndex index = new PositionIndex(0);
        for (int i = 0; i < 6; i++) {
            assertTrue(index.reserve(i));
        }
        assertEquals(-1, index.contiguous(), "nothing is readable while every batch is in flight");

        index.commit(2, 102);
        index.commit(0, 100);
        assertEquals(0, index.contiguous(), "0 alone, since 1 is still in flight");
        index.commit(1, 101);
        assertEquals(2, index.contiguous(), "0..2 once the gap closes");

        index.commit(5, 105);
        index.commit(4, 104);
        index.commit(3, 103);
        assertEquals(5, index.contiguous());
    }

    @Test
    void putAndReserveShareOneSlotSpace() {
        PositionIndex index = new PositionIndex(0);
        assertTrue(index.put(0, 10));
        assertFalse(index.reserve(0), "a stored position cannot then be reserved");
        assertTrue(index.reserve(1));
        assertFalse(index.put(1, 11), "a reserved position cannot then be stored directly");
    }
}
