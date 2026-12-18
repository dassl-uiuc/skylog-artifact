package org.dassl.skylog.corfu;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import com.google.protobuf.ByteString;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.store.BatchCodec;
import org.junit.jupiter.api.Test;

/**
 * The batch object format: what a record has to survive being written to an object store and read
 * back, and what has to be detectable when it does not.
 */
class BatchCodecTest {

    private static Entry entry(long position, long epoch, byte[] payload) {
        return Entry.newBuilder()
                .setPosition(position)
                .setEpoch(epoch)
                .setPayload(ByteString.copyFrom(payload))
                .setWriterId("client-" + (position % 7))
                .setWriterSeq(position * 3)
                .build();
    }

    /** A 4 KB record whose first eight bytes are a timestamp, as the benchmark's are. */
    private static byte[] payload(int size, long stamp) {
        byte[] bytes = new byte[size];
        ByteBuffer.wrap(bytes).putLong(stamp);
        for (int i = 8; i < size; i++) {
            bytes[i] = (byte) (i + stamp);
        }
        return bytes;
    }

    @Test
    void everyRecordRoundTripsWithItsPayloadByteForByte() throws Exception {
        List<Entry> written = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            written.add(entry(1000 + i, 3, payload(4096, 0xCAFEL + i)));
        }
        byte[] object = BatchCodec.encode(written, 3);

        assertEquals(64, BatchCodec.recordCount(object));
        assertEquals(3, BatchCodec.epochOf(object));

        List<Entry> read = BatchCodec.decode(object);
        assertEquals(written.size(), read.size());
        for (int i = 0; i < written.size(); i++) {
            assertEquals(written.get(i).getPosition(), read.get(i).getPosition());
            assertEquals(written.get(i).getEpoch(), read.get(i).getEpoch());
            assertEquals(written.get(i).getWriterId(), read.get(i).getWriterId());
            assertEquals(written.get(i).getWriterSeq(), read.get(i).getWriterSeq());
            assertArrayEquals(written.get(i).getPayload().toByteArray(),
                    read.get(i).getPayload().toByteArray(),
                    "payload changed at record " + i);
        }
    }

    /**
     * The producer's send timestamp lives in the first eight bytes and the consumer subtracts it
     * to get end-to-end latency, so a codec that padded or re-encoded payloads would silently
     * corrupt every measurement rather than fail a test.
     */
    @Test
    void theLeadingTimestampSurvivesUntouched() throws Exception {
        final long stamp = 0x0123456789ABCDEFL;
        byte[] object = BatchCodec.encode(List.of(entry(7, 1, payload(4096, stamp))), 1);
        Entry back = BatchCodec.recordAt(object, 0);
        assertEquals(stamp, ByteBuffer.wrap(back.getPayload().toByteArray()).getLong());
    }

    /**
     * Positions in one batch are an arbitrary set, not a run: the sequencer hands them to many
     * concurrent clients, so what arrives in one window is whatever happened to arrive.
     */
    @Test
    void aBatchHoldsScatteredPositions() throws Exception {
        long[] positions = {5, 9, 10, 40, 41, 3000, 3001, 12};
        List<Entry> written = new ArrayList<>();
        for (long p : positions) {
            written.add(entry(p, 2, payload(128, p)));
        }
        byte[] object = BatchCodec.encode(written, 2);

        for (int i = 0; i < positions.length; i++) {
            assertEquals(positions[i], BatchCodec.recordAt(object, i).getPosition(),
                    "record " + i + " should keep the position it was encoded with");
        }
    }

    @Test
    void recordAtReachesEveryIndexIndependently() throws Exception {
        List<Entry> written = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            written.add(entry(i, 1, payload(64 + i, i)));
        }
        byte[] object = BatchCodec.encode(written, 1);

        // Backwards, so a stateful cursor bug cannot pass by accident.
        for (int i = 31; i >= 0; i--) {
            Entry back = BatchCodec.recordAt(object, i);
            assertEquals(i, back.getPosition());
            assertArrayEquals(written.get(i).getPayload().toByteArray(),
                    back.getPayload().toByteArray());
        }
    }

    @Test
    void junkRecordsKeepTheirFlagAndEmptyPayload() throws Exception {
        Entry junk = Entry.newBuilder()
                .setPosition(11).setEpoch(1).setPayload(ByteString.EMPTY)
                .setWriterId("filler").setJunk(true).build();
        byte[] object = BatchCodec.encode(List.of(entry(10, 1, payload(64, 1)), junk), 1);

        assertFalse(BatchCodec.recordAt(object, 0).getJunk());
        Entry back = BatchCodec.recordAt(object, 1);
        assertTrue(back.getJunk(), "a hole fill must still read back as junk");
        assertEquals(0, back.getPayload().size());
        assertEquals("filler", back.getWriterId());
    }

    @Test
    void aFlippedBitInTheDirectoryIsDetected() throws Exception {
        List<Entry> written = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            written.add(entry(100 + i, 1, payload(256, i)));
        }
        byte[] object = BatchCodec.encode(written, 1);

        // Corrupt a position inside the directory, which is what the header CRC covers.
        object[40] ^= 0x01;
        IOException e = assertThrows(IOException.class, () -> BatchCodec.recordAt(object, 0));
        assertTrue(e.getMessage().contains("checksum"), "expected a checksum complaint, got: " + e);
    }

    @Test
    void aTruncatedOrForeignObjectIsRejected() {
        assertThrows(IOException.class, () -> BatchCodec.recordCount(new byte[4]));
        assertThrows(IOException.class,
                () -> BatchCodec.recordCount("not a batch object at all, but long enough"
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }

    @Test
    void askingForARecordOutsideTheBatchFails() throws Exception {
        byte[] object = BatchCodec.encode(List.of(entry(1, 1, payload(32, 1))), 1);
        assertThrows(IOException.class, () -> BatchCodec.recordAt(object, 1));
        assertThrows(IOException.class, () -> BatchCodec.recordAt(object, -1));
    }

    @Test
    void anEmptyBatchIsRefusedRatherThanWritten() {
        assertThrows(IllegalArgumentException.class, () -> BatchCodec.encode(List.of(), 1));
    }

    /** Framing has to stay a small fraction of a 4 KB record, or batching costs more than it saves. */
    @Test
    void framingOverheadStaysSmall() {
        List<Entry> written = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            written.add(entry(i, 1, payload(4096, i)));
        }
        int payloadBytes = 100 * 4096;
        int encoded = BatchCodec.encode(written, 1).length;
        int overhead = encoded - payloadBytes;
        assertTrue(overhead < payloadBytes / 20,
                "framing added " + overhead + " bytes to " + payloadBytes + ", over 5%");
    }
}
