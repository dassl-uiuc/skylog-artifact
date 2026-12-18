package org.dassl.skylog.corfu.state;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;

/**
 * The durable record of what this storage unit has written.
 *
 * <p>{@link PositionIndex} is what makes write-once enforceable -- it is the thing that answers
 * "is this position already taken?" -- and until this class existed it lived only in memory. It
 * survived a restart purely because nothing ever purged the Raft log, so Ratis replayed every
 * entry from index 0 and rebuilt it on the way past. That worked, but it made a safety property
 * depend on an unstated coupling to log retention, and it made startup cost grow without bound
 * with the length of the log.
 *
 * <p>Used by both disk engines. Under the Raft engine a record's locator is its Raft log index;
 * under the primary-backup engine it is a byte offset into {@code records.log}. The primary-backup
 * engine has no replayable log at all -- nothing else on disk knows where a position's bytes are --
 * so there this file is the only durable copy of that mapping.
 *
 * <p>So the index is now written down as it is built: each applied entry appends one fixed-width
 * record here, carrying the position, the Raft entry that filled it, and that entry's term.
 *
 * <p>Nothing reads it back. Recovery is deliberately out of scope for this baseline -- every run
 * starts from an empty data directory -- so this is the durable record a Corfu storage unit is
 * supposed to keep, written on the path where it must be written, and no replay path that would
 * go untested. Reinstating recovery means replaying these records into a {@link PositionIndex}
 * and resuming Raft from the last term/index recorded here.
 *
 * <p><b>Durability matches the Raft log's, deliberately.</b> Records go through the page cache and
 * are forced only when {@code corfu.fsync=always}, which is the same setting that governs the log
 * itself. Forcing here while the log is unforced would be incoherent -- the index would survive a
 * power cut naming entries that did not -- and it would put an fsync on the append path that the
 * Kafka baseline is not paying. On a process crash (the case that is actually handled) the page
 * cache survives and both are intact.
 *
 * <p>Records are fixed-width and append-only, so a torn tail from a crash mid-write is detected
 * by length and truncated on replay.
 */
public final class IndexJournal implements Closeable {

    private static final Logger LOGGER = LoggerFactory.getLogger(IndexJournal.class);

    /**
     * {@code type(1) + value(8) + locator(8) + term(8)}.
     *
     * <p>{@code locator} is where the bytes are, in whatever terms the engine that wrote it uses:
     * a Raft log index under the Raft engine, a byte offset into {@code records.log} under the
     * primary-backup one. Fixed-width either way, so the framing does not depend on which.
     */
    static final int RECORD_BYTES = 25;

    private static final byte TYPE_APPEND = 1;
    private static final byte TYPE_SEAL = 2;

    private final File file;
    private final RandomAccessFile raf;
    private final FileChannel channel;
    private final boolean fsync;
    private final ByteBuffer buffer = ByteBuffer.allocate(RECORD_BYTES);

    public IndexJournal(File dir, boolean fsync) throws IOException {
        if (!dir.exists() && !dir.mkdirs() && !dir.exists()) {
            throw new IOException("cannot create state machine dir " + dir);
        }
        this.file = new File(dir, "positions.idx");
        this.raf = new RandomAccessFile(file, "rw");
        this.channel = raf.getChannel();
        this.fsync = fsync;
    }

    /** Records that {@code position} is taken, and by which Raft entry. */
    public void recordAppend(long position, long raftIndex, long term) throws IOException {
        write(TYPE_APPEND, position, raftIndex, term);
    }

    /**
     * Records that {@code position} is taken, and the byte offset holding it.
     *
     * <p>For an engine with no Raft log and so no term to resume from. The term field is written
     * as zero rather than dropped, so every record in this file is the same width and a replay can
     * frame them without knowing which engine wrote them.
     */
    public void recordAppendAt(long position, long byteOffset) throws IOException {
        write(TYPE_APPEND, position, byteOffset, 0L);
    }

    /** Records an epoch change for an engine with no Raft term to resume from. */
    public void recordSealAt(long newEpoch) throws IOException {
        write(TYPE_SEAL, newEpoch, 0L, 0L);
    }

    /** Records an epoch change, so a recovered replica still refuses stale-epoch writes. */
    public void recordSeal(long newEpoch, long raftIndex, long term) throws IOException {
        write(TYPE_SEAL, newEpoch, raftIndex, term);
    }

    private synchronized void write(byte type, long value, long locator, long term)
            throws IOException {
        buffer.clear();
        buffer.put(type).putLong(value).putLong(locator).putLong(term);
        buffer.flip();
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
        if (fsync) {
            channel.force(false);
        }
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
