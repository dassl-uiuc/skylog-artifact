package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32C;

import com.google.protobuf.ByteString;
import org.dassl.skylog.corfu.proto.Entry;

/**
 * Turns a batch of entries into one self-describing object, and reads records back out of it.
 *
 * <p>The layout is a header, then a directory, then the payloads:
 *
 * <pre>
 *   header     magic | version | recordCount | firstPosition | lastPosition | epoch | headerCrc
 *   directory  recordCount x { position, epoch, writerSeq, payloadOffset, payloadLength, flags,
 *                              writerId }
 *   payloads   the record bytes, back to back, verbatim
 *   trailer    payloadCrc
 * </pre>
 *
 * <p>Three properties this shape buys, each of which something depends on:
 *
 * <ul>
 *   <li><b>Positions are stored per record, not implied.</b> The sequencer hands positions to many
 *       concurrent clients, so the records that arrive at one server within a batch window are an
 *       arbitrary set rather than a contiguous run. A batch cannot be described by a range.
 *   <li><b>The directory precedes the payloads</b>, so a cold read can fetch the index of an
 *       object without its bytes and then range-read just the record it wants.
 *   <li><b>Payloads are stored verbatim and contiguous.</b> The benchmark reads a send timestamp
 *       out of the first eight bytes of every record, so nothing may wrap, pad or re-encode them.
 * </ul>
 *
 * <p>The CRCs guard against a bug in this class rather than against transport corruption, which
 * both object stores already check on their own.
 */
public final class BatchCodec {

    private BatchCodec() {}

    private static final int MAGIC = 0x43524642;   // "CRFB"
    private static final short VERSION = 1;
    private static final int FLAG_JUNK = 1;

    /** magic, version, pad, count, first, last, epoch, crc */
    private static final int HEADER_BYTES = 4 + 2 + 2 + 4 + 8 + 8 + 8 + 4;

    /**
     * One directory entry's fixed part, before the writer id's bytes:
     * position, epoch, writerSeq, payloadOffset, payloadLength, flags, idLength.
     */
    private static final int DIR_FIXED_BYTES = 8 + 8 + 8 + 4 + 4 + 4 + 4;

    /**
     * Serializes {@code entries} in the order given -- which is the order their record indices
     * refer to, so a locator built against this list stays valid.
     */
    public static byte[] encode(List<Entry> entries, long epoch) {
        if (entries.isEmpty()) {
            throw new IllegalArgumentException("refusing to write an empty batch");
        }
        if (entries.size() > Locator.MAX_RECORD + 1) {
            throw new IllegalArgumentException("batch of " + entries.size()
                    + " exceeds the " + (Locator.MAX_RECORD + 1) + " a locator can index");
        }

        long first = Long.MAX_VALUE;
        long last = Long.MIN_VALUE;
        int payloadBytes = 0;
        for (Entry e : entries) {
            first = Math.min(first, e.getPosition());
            last = Math.max(last, e.getPosition());
            payloadBytes += e.getPayload().size();
        }

        // Directory first, so payload offsets are known before anything is written.
        int directoryBytes = 0;
        List<byte[]> writerIds = new ArrayList<>(entries.size());
        for (Entry e : entries) {
            byte[] id = e.getWriterId().getBytes(StandardCharsets.UTF_8);
            writerIds.add(id);
            directoryBytes += DIR_FIXED_BYTES + id.length;
        }
        final int payloadStart = HEADER_BYTES + directoryBytes;

        ByteBuffer buf = ByteBuffer.allocate(payloadStart + payloadBytes + 4);

        buf.putInt(MAGIC);
        buf.putShort(VERSION);
        buf.putShort((short) 0);
        buf.putInt(entries.size());
        buf.putLong(first);
        buf.putLong(last);
        buf.putLong(epoch);
        final int crcSlot = buf.position();
        buf.putInt(0);   // header crc, filled in below

        int offset = payloadStart;
        for (int i = 0; i < entries.size(); i++) {
            Entry e = entries.get(i);
            byte[] id = writerIds.get(i);
            buf.putLong(e.getPosition());
            buf.putLong(e.getEpoch());
            buf.putLong(e.getWriterSeq());
            buf.putInt(offset);
            buf.putInt(e.getPayload().size());
            buf.putInt(e.getJunk() ? FLAG_JUNK : 0);
            buf.putInt(id.length);
            buf.put(id);
            offset += e.getPayload().size();
        }

        CRC32C headerCrc = new CRC32C();
        headerCrc.update(buf.array(), 0, crcSlot);
        headerCrc.update(buf.array(), crcSlot + 4, payloadStart - crcSlot - 4);
        buf.putInt(crcSlot, (int) headerCrc.getValue());

        for (Entry e : entries) {
            e.getPayload().copyTo(buf);
        }

        CRC32C payloadCrc = new CRC32C();
        payloadCrc.update(buf.array(), payloadStart, payloadBytes);
        buf.putInt((int) payloadCrc.getValue());

        return buf.array();
    }

    /** The one record at {@code recordIndex}, without decoding the rest of the batch. */
    public static Entry recordAt(byte[] object, int recordIndex) throws IOException {
        Header header = header(object);
        if (recordIndex < 0 || recordIndex >= header.count) {
            throw new IOException("record " + recordIndex + " outside a batch of " + header.count);
        }
        ByteBuffer buf = ByteBuffer.wrap(object);
        buf.position(HEADER_BYTES);
        for (int i = 0; i < recordIndex; i++) {
            skipDirectoryEntry(buf);
        }
        return readRecord(buf, object);
    }

    /** Every record, in the order they were encoded. Used to rebuild an index. */
    public static List<Entry> decode(byte[] object) throws IOException {
        Header header = header(object);
        ByteBuffer buf = ByteBuffer.wrap(object);
        buf.position(HEADER_BYTES);
        List<Entry> out = new ArrayList<>(header.count);
        for (int i = 0; i < header.count; i++) {
            out.add(readRecord(buf, object));
        }
        return out;
    }

    /** How many records a batch holds, read from the header alone. */
    public static int recordCount(byte[] object) throws IOException {
        return header(object).count;
    }

    public static long epochOf(byte[] object) throws IOException {
        return header(object).epoch;
    }

    // ---- internals ---------------------------------------------------------------------------

    private static void skipDirectoryEntry(ByteBuffer buf) {
        buf.position(buf.position() + DIR_FIXED_BYTES - 4);
        int idLength = buf.getInt();
        buf.position(buf.position() + idLength);
    }

    private static Entry readRecord(ByteBuffer buf, byte[] object) throws IOException {
        long position = buf.getLong();
        long epoch = buf.getLong();
        long writerSeq = buf.getLong();
        int payloadOffset = buf.getInt();
        int payloadLength = buf.getInt();
        int flags = buf.getInt();
        int idLength = buf.getInt();
        byte[] id = new byte[idLength];
        buf.get(id);

        if (payloadOffset < 0 || payloadLength < 0
                || (long) payloadOffset + payloadLength > object.length) {
            throw new IOException("record at " + position + " points outside the object");
        }
        return Entry.newBuilder()
                .setPosition(position)
                .setEpoch(epoch)
                .setWriterSeq(writerSeq)
                .setWriterId(new String(id, StandardCharsets.UTF_8))
                .setJunk((flags & FLAG_JUNK) != 0)
                .setPayload(ByteString.copyFrom(object, payloadOffset, payloadLength))
                .build();
    }

    private static Header header(byte[] object) throws IOException {
        if (object.length < HEADER_BYTES) {
            throw new IOException("object is " + object.length + " bytes, too short for a header");
        }
        ByteBuffer buf = ByteBuffer.wrap(object);
        if (buf.getInt() != MAGIC) {
            throw new IOException("not a Corfu batch object");
        }
        short version = buf.getShort();
        if (version != VERSION) {
            throw new IOException("batch version " + version + ", expected " + VERSION);
        }
        buf.getShort();
        int count = buf.getInt();
        long first = buf.getLong();
        long last = buf.getLong();
        long epoch = buf.getLong();
        int storedCrc = buf.getInt();

        if (count <= 0) {
            throw new IOException("batch claims " + count + " records");
        }

        // The directory has to be walked to know where the payloads start, and the header CRC
        // covers both -- so verify after the walk rather than trusting the count to size it.
        int directoryEnd = HEADER_BYTES;
        ByteBuffer walk = ByteBuffer.wrap(object);
        walk.position(HEADER_BYTES);
        for (int i = 0; i < count; i++) {
            if (walk.remaining() < DIR_FIXED_BYTES) {
                throw new IOException("directory truncated at record " + i);
            }
            skipDirectoryEntry(walk);
            directoryEnd = walk.position();
        }

        CRC32C crc = new CRC32C();
        int crcSlot = HEADER_BYTES - 4;
        crc.update(object, 0, crcSlot);
        crc.update(object, crcSlot + 4, directoryEnd - crcSlot - 4);
        if ((int) crc.getValue() != storedCrc) {
            throw new IOException("batch header/directory checksum mismatch");
        }
        return new Header(count, first, last, epoch);
    }

    private record Header(int count, long first, long last, long epoch) {}
}
