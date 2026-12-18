package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;

import org.dassl.skylog.corfu.store.InMemoryObjectStore;
import org.dassl.skylog.corfu.store.Locator;
import org.dassl.skylog.corfu.store.ObjectStore;
import org.junit.jupiter.api.Test;

/**
 * The object-store contract, and the locator that addresses into it.
 *
 * <p>Written against the in-memory implementation, but every assertion here is about behaviour the
 * real backends share -- so when {@code S3ObjectStore} and {@code AzureBlobObjectStore} arrive
 * this becomes the shared contract they are held to.
 */
class ObjectStoreTest {

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void anObjectReadsBackExactly() throws Exception {
        try (ObjectStore store = new InMemoryObjectStore()) {
            store.put("a/b/c", bytes("hello"));
            assertArrayEquals(bytes("hello"), store.get("a/b/c"));
        }
    }

    @Test
    void aMissingObjectFailsRatherThanReturningNothing() throws Exception {
        try (ObjectStore store = new InMemoryObjectStore()) {
            assertThrows(IOException.class, () -> store.get("nope"));
            assertThrows(IOException.class, () -> store.getRange("nope", 0, 4));
        }
    }

    /** Serving one record out of a batch must not pull the whole object across. */
    @Test
    void rangeReadsReturnJustTheRequestedSlice() throws Exception {
        try (ObjectStore store = new InMemoryObjectStore()) {
            store.put("k", bytes("0123456789"));
            assertArrayEquals(bytes("0123"), store.getRange("k", 0, 4));
            assertArrayEquals(bytes("456"), store.getRange("k", 4, 3));
            assertArrayEquals(bytes("789"), store.getRange("k", 7, 3));
            // Past the end clamps rather than failing, as both real stores do.
            assertArrayEquals(bytes("89"), store.getRange("k", 8, 99));
            assertThrows(IOException.class, () -> store.getRange("k", 11, 1));
        }
    }

    /**
     * Recovery walks a set's prefix and expects position order. Keys are zero-padded so
     * lexicographic order is numeric order, and this is what checks the store honours it.
     */
    @Test
    void listingIsPrefixScopedAndLexicographic() throws Exception {
        try (ObjectStore store = new InMemoryObjectStore()) {
            store.put("set/b/0000000010", bytes("ten"));
            store.put("set/b/0000000002", bytes("two"));
            store.put("set/b/0000000001", bytes("one"));
            store.put("set/other/0000000003", bytes("elsewhere"));
            store.put("different/0000000004", bytes("far away"));

            List<String> keys = store.list("set/b/");
            assertEquals(List.of("set/b/0000000001", "set/b/0000000002", "set/b/0000000010"),
                    keys, "zero-padded keys must list in numeric order");

            assertEquals(1, store.list("set/other/").size());
            assertTrue(store.list("nothing/").isEmpty());
        }
    }

    @Test
    void deleteRemovesAnObject() throws Exception {
        try (ObjectStore store = new InMemoryObjectStore()) {
            store.put("k", bytes("v"));
            store.delete("k");
            assertThrows(IOException.class, () -> store.get("k"));
            store.delete("k");   // deleting what is not there is not an error
        }
    }

    /** The engine reuses buffers, so the store must not alias what it was handed or hands back. */
    @Test
    void storedBytesAreCopiedNotAliased() throws Exception {
        try (InMemoryObjectStore store = new InMemoryObjectStore()) {
            byte[] written = bytes("original");
            store.put("k", written);
            written[0] = 'X';
            assertArrayEquals(bytes("original"), store.get("k"),
                    "mutating the caller's buffer must not change the stored object");

            byte[] first = store.get("k");
            byte[] second = store.get("k");
            assertNotSame(first, second);
            first[0] = 'Y';
            assertArrayEquals(bytes("original"), store.get("k"),
                    "mutating a returned buffer must not change the stored object");
        }
    }

    @Test
    void putsAndGetsAreCounted() throws Exception {
        try (InMemoryObjectStore store = new InMemoryObjectStore()) {
            store.put("a", bytes("1"));
            store.put("b", bytes("22"));
            store.get("a");
            assertEquals(2, store.putCount());
            assertEquals(1, store.getCount());
            assertEquals(2, store.objectCount());
            assertEquals(3, store.byteCount());
        }
    }

    // ---- locator -------------------------------------------------------------------------------

    @Test
    void aLocatorRoundTripsBothHalves() {
        long[][] cases = {{0, 0}, {1, 0}, {0, 1}, {12345, 678}, {Locator.MAX_BATCH, 0},
                {0, Locator.MAX_RECORD}, {Locator.MAX_BATCH, Locator.MAX_RECORD}};
        for (long[] c : cases) {
            long locator = Locator.of(c[0], (int) c[1]);
            assertTrue(locator >= 0,
                    "a packed locator must stay non-negative so it cannot collide with the "
                            + "index's absent/reserved sentinels: " + c[0] + "/" + c[1]);
            assertEquals(c[0], Locator.batchSeq(locator));
            assertEquals(c[1], Locator.recordIndex(locator));
        }
    }

    @Test
    void distinctBatchesAndRecordsGiveDistinctLocators() {
        assertEquals(Locator.of(5, 3), Locator.of(5, 3));
        assertTrue(Locator.of(5, 3) != Locator.of(5, 4));
        assertTrue(Locator.of(5, 3) != Locator.of(6, 3));
        // Adjacent batches must not overlap in record space.
        assertTrue(Locator.of(5, Locator.MAX_RECORD) < Locator.of(6, 0));
    }

    @Test
    void anOutOfRangeLocatorIsRefusedRatherThanTruncated() {
        assertThrows(IllegalArgumentException.class, () -> Locator.of(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> Locator.of(0, -1));
        assertThrows(IllegalArgumentException.class, () -> Locator.of(Locator.MAX_BATCH + 1, 0));
        assertThrows(IllegalArgumentException.class, () -> Locator.of(0, Locator.MAX_RECORD + 1));
    }

    /** Unpacking a sentinel would silently produce a nonsense batch number, so it must throw. */
    @Test
    void unpackingASentinelIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> Locator.batchSeq(-1));
        assertThrows(IllegalArgumentException.class, () -> Locator.recordIndex(-2));
    }
}
