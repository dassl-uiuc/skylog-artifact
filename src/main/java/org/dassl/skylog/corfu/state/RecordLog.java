package org.dassl.skylog.corfu.state;

import org.dassl.skylog.corfu.proto.Entry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

/**
 * Where a primary-backup replica's records actually live.
 *
 * <p>The other two engines each already have somewhere to put bytes: the Raft engine writes them
 * into the replicated log and reads them back out of it, and the object engine uploads them to a
 * bucket. A primary-backup replica has neither, so this is that place -- an append-only file of
 * whole entries, one per record, with the offset of each recorded in a {@link PositionIndex}.
 *
 * <p>That makes the read path the same shape as Kafka's: a position resolves to a file offset, and
 * the read is a {@code pread} against a file with the page cache underneath, where the operating
 * system decides whether it touches a disk. There is deliberately no in-memory cache of entries in
 * front of this. The other two engines keep a {@link TailCache} and answer tailing reads out of
 * application memory, which is a structural advantage neither Kafka nor Inkless has; this engine
 * does not, so its reads are honest about what they cost.
 *
 * <p><b>Durability matches the Raft log's, deliberately.</b> Writes go through the page cache and
 * are forced only under {@code corfu.fsync=always}, exactly as {@link IndexJournal} and the Ratis
 * log are configured. The whole point of this engine is to be comparable to the Raft one, so it
 * has to acknowledge at the same durability level -- an fsync here that Ratis is not paying would
 * make every latency number a comparison of two different guarantees.
 *
 * <p>Records are length-prefixed and append-only, so a torn tail from a crash mid-write is
 * detectable by length. Nothing reads this back at startup: recovery is out of scope for this
 * baseline, as it is for the other engines, and every run starts from an empty data directory.
 */
public final class RecordLog implements Closeable {

    private static final Logger LOGGER = LoggerFactory.getLogger(RecordLog.class);

    /** Length prefix on each record, so a scan can find the next one and spot a torn tail. */
    private static final int LENGTH_BYTES = 4;

    private final File file;
    private final RandomAccessFile raf;
    private final FileChannel channel;
    private final boolean fsync;

    /** Next byte to write at. Guarded by {@code this}, and the offset handed back to the index. */
    private long writeOffset;

    /** Records written, for sizing a read window against the payloads actually in use. */
    private volatile long recordsWritten;

    public RecordLog(File dir, boolean fsync) throws IOException {
        if (!dir.exists() && !dir.mkdirs() && !dir.exists()) {
            throw new IOException("cannot create record log dir " + dir);
        }
        this.file = new File(dir, "records.log");
        this.raf = new RandomAccessFile(file, "rw");
        this.channel = raf.getChannel();
        this.fsync = fsync;
        this.writeOffset = channel.size();
    }

    /**
     * Appends one entry, answering with the offset it landed at.
     *
     * <p>The offset is what goes into the {@link PositionIndex}, which is why this returns it
     * rather than taking the position: this class knows nothing about positions, and the index
     * knows nothing about files.
     *
     * @return the byte offset to pass to {@link #read}, always non-negative so it never collides
     *         with the index's sentinels
     */
    public synchronized long append(Entry entry) throws IOException {
        byte[] body = entry.toByteArray();
        ByteBuffer buffer = ByteBuffer.allocate(LENGTH_BYTES + body.length);
        buffer.putInt(body.length).put(body).flip();
        long offset = writeOffset;
        recordsWritten++;
        // Positional, not the channel's own cursor: reads use the same channel concurrently and a
        // shared cursor would make the two interleave.
        while (buffer.hasRemaining()) {
            writeOffset += channel.write(buffer, writeOffset);
        }
        if (fsync) {
            channel.force(false);
        }
        return offset;
    }

    /**
     * Reads back the entry at {@code offset}, or null if it cannot be read.
     *
     * <p>Not synchronized: {@code FileChannel} positional reads are safe to issue concurrently,
     * and holding the write lock here would serialize every read behind every append -- which on
     * this engine is the whole append path.
     */
    public Entry read(long offset) {
        try {
            ByteBuffer header = ByteBuffer.allocate(LENGTH_BYTES);
            if (readFully(header, offset) < 0) {
                return null;
            }
            int length = header.flip().getInt();
            if (length <= 0) {
                LOGGER.warn("record at offset {} has implausible length {}", offset, length);
                return null;
            }
            ByteBuffer body = ByteBuffer.allocate(length);
            if (readFully(body, offset + LENGTH_BYTES) < 0) {
                // A short read here is the torn tail of a crashed write, not corruption.
                LOGGER.warn("record at offset {} is truncated", offset);
                return null;
            }
            return Entry.parseFrom(body.flip());
        } catch (Exception e) {
            LOGGER.warn("failed to read record at offset {}", offset, e);
            return null;
        }
    }

    /**
     * Reads a contiguous run of records starting at {@code offset} in one pass.
     *
     * <p>Kafka resolves a fetch to one range of one segment and hands it to {@code sendfile()}
     * without the broker decoding a record at all; reading one record at a time instead costs two
     * {@code pread}s and a protobuf parse each. This is the same shape, minus the zero-copy.
     *
     * <p><b>File order is write order, not position order.</b> A position is reserved under a lock
     * and the record is written outside it, so two concurrent appends routinely reach the file in
     * the opposite order from their positions -- with 60 client threads, constantly. A window
     * therefore holds a run of records that is contiguous in the *file* and may be scrambled by
     * position, which is why this stops at the first position that does not follow the last. An
     * earlier version assumed the two orders agreed and returned the window as it found it; the
     * consumer's ordering check caught it, at 209k out-of-order records in a single run.
     *
     * <p>Not zero-copy: records still have to be decoded, because they leave over gRPC rather than
     * as raw log bytes. What this removes is the per-record syscall.
     *
     * <p><b>The window is sized to the batch, not to {@code maxBytes}.</b> maxBytes is a ceiling
     * (8 MB by default), not a request. An earlier version allocated and read that much per fetch
     * regardless of how many records were wanted, which cost more in over-read and allocation than
     * the syscalls it saved -- it measured as a 28% drop in consumer throughput. The estimate below
     * is maxRecords at the observed mean record size; a window that falls short just means the next
     * fetch picks up where this one stopped.
     *
     * @return bytes consumed, so the caller can advance its offset
     */
    public long readRun(long offset, long firstPosition, int maxRecords, int maxBytes,
                        java.util.List<Entry> out) {
        long end;
        synchronized (this) {
            end = writeOffset;      // never read into what is still being written
        }
        if (offset >= end) {
            return 0;
        }
        long estimate = (long) maxRecords * (averageRecordBytes() + LENGTH_BYTES);
        long cap = Math.min(Math.max(maxBytes, 0) + 64L * 1024, estimate + 64L * 1024);
        int want = (int) Math.min(cap, end - offset);
        if (want <= 0) {
            return 0;
        }
        ByteBuffer buffer = ByteBuffer.allocate(want);
        try {
            long at = offset;
            while (buffer.hasRemaining()) {
                int n = channel.read(buffer, at);
                if (n < 0) {
                    break;
                }
                at += n;
            }
        } catch (IOException e) {
            LOGGER.warn("failed to read run at offset {}", offset, e);
            return 0;
        }
        buffer.flip();

        long consumed = 0;
        int bytes = 0;
        long expected = firstPosition;
        while (out.size() < maxRecords && bytes < maxBytes
                && buffer.remaining() >= LENGTH_BYTES) {
            buffer.mark();
            int length = buffer.getInt();
            if (length <= 0 || length > buffer.remaining()) {
                // The window ended mid-record. Not an error -- it is where the window fell, and
                // the next fetch resumes from the offset already consumed.
                buffer.reset();
                break;
            }
            byte[] body = new byte[length];
            buffer.get(body);
            final Entry entry;
            try {
                entry = Entry.parseFrom(body);
            } catch (Exception e) {
                LOGGER.warn("undecodable record at offset {}", offset + consumed, e);
                break;
            }
            if (entry.getPosition() != expected) {
                // The next record in the file is not the next position: a concurrent append landed
                // out of order. Stop here and let the caller fall back for the rest -- returning it
                // would hand the reader a record out of sequence.
                break;
            }
            out.add(entry);
            bytes += entry.getPayload().size();
            consumed += LENGTH_BYTES + length;
            expected++;
        }
        return consumed;
    }

    /**
     * Mean bytes per record so far, for sizing a read window.
     *
     * <p>Falls back to 4 KB before anything is written, which is this benchmark's record size. A
     * wrong guess costs a short read and a second fetch, never correctness.
     */
    private int averageRecordBytes() {
        long n = recordsWritten;
        if (n <= 0) {
            return 4096;
        }
        long avg;
        synchronized (this) {
            avg = writeOffset / n;
        }
        return (int) Math.max(64, Math.min(avg, 1 << 20));
    }

    /** Fills {@code buffer} from {@code offset}, or returns -1 if the file ends first. */
    private int readFully(ByteBuffer buffer, long offset) throws IOException {
        long at = offset;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, at);
            if (n < 0) {
                return -1;
            }
            at += n;
        }
        return 0;
    }

    /** Bytes written so far, for logging and tests. */
    public synchronized long size() {
        return writeOffset;
    }

    public File file() {
        return file;
    }

    @Override
    public synchronized void close() throws IOException {
        try {
            channel.force(true);
        } finally {
            raf.close();
        }
    }
}
