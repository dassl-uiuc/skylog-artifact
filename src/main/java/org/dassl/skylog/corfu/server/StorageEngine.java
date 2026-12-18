package org.dassl.skylog.corfu.server;

import java.io.IOException;
import java.util.List;

import org.dassl.skylog.corfu.proto.Entry;

/**
 * One replica set's storage, behind the operations the rest of the server needs from it.
 *
 * <p>The set is the unit of the cross-cloud chain, and how it keeps its bytes is its own business.
 * {@link CorfuStateMachine} keeps them in a Raft log replicated across three peers; an
 * object-storage engine keeps them in one regional bucket. Both answer the same questions, so
 * {@link StorageService}, {@link MarkPublisher} and {@link CorfuServer} are written against this
 * interface and never learn which is underneath.
 *
 * <p>The method set is not invented here -- it is exactly what those three classes already called
 * on {@code CorfuStateMachine}, which is why extracting it changes no behaviour.
 *
 * <p>Two properties every implementation owes its callers, both of which the Raft engine gets
 * from Ratis and any other engine has to arrange for itself:
 *
 * <ul>
 *   <li><b>Nothing is readable before it is durable.</b> {@link #highestReadable} bounds every
 *       read, and a position may only count towards it once the bytes behind it are safe. Any
 *       cache in front is advisory: it may hold more than is readable, but it may never widen
 *       what {@code highestReadable} admits.
 *   <li><b>Write-once is decided in one place.</b> The first writer to a position wins, and every
 *       later one is told who won -- which is what lets a client run without a sequencer at all.
 * </ul>
 */
public interface StorageEngine extends AutoCloseable {

    // ---- reads -------------------------------------------------------------------------------

    /**
     * Copies entries from {@code from} upward into {@code out}, stopping at the first of:
     * {@code maxEntries}, {@code maxBytes}, or the readable bound.
     *
     * @return the next position to ask for, which is where a reader resumes
     */
    long readRange(long from, int maxEntries, int maxBytes, boolean committed, List<Entry> out);

    /**
     * The highest position a reader may be shown: the gap-free prefix, further bounded by the
     * chain tail's commit mark unless this set is the tail or the caller asked for LOCAL.
     */
    long highestReadable(boolean committed);

    /** The entry at {@code position}, or null if this set does not hold it. */
    Entry entryAt(long position);

    /**
     * Whether {@code position} is a gap that will never fill on its own -- a token handed out and
     * abandoned. A reader fills these rather than waiting forever.
     */
    boolean isHole(long position);

    // ---- watermarks --------------------------------------------------------------------------

    /** Highest position ever stored here. Runs ahead of the readable prefix under concurrency. */
    long maxWritten();

    /** Highest position with no gap at or below it. */
    long maxContiguous();

    /** How far the chain tail says the log is globally durable. */
    long commitMark();

    /** Writes below this epoch are refused; raised by a seal. */
    long minEpoch();

    long currentEpoch();

    // ---- chain -------------------------------------------------------------------------------

    /** Called on a non-tail set when the tail publishes its prefix upstream. */
    void observeCommitMark(long mark);

    /**
     * The notifier a parked read waits on, signalled whenever this engine's readable bound moves.
     *
     * <p>Exists so a caught-up reader can be woken rather than made to poll, which is what Kafka's
     * fetch purgatory does. Every engine owns one and signals it from the two places the bound can
     * advance: publishing a locally stored position, and observing a commit mark from the tail.
     */
    ReadableWatch readableWatch();

    String setName();

    boolean isChainTail();

    void setChainTail(boolean nowChainTail);

    // ---- layout ------------------------------------------------------------------------------

    /**
     * Admits this set into the layout at {@code startPosition} and {@code epoch}. Re-bases an
     * empty set that has just been added by a dup or a move-mirror.
     */
    void admit(long startPosition, long epoch);

    /**
     * Shuts out every writer below {@code newEpoch} and reports this set's final marks.
     *
     * <p>The marks must be final when this returns: {@code CorfuAdmin} activates the next epoch's
     * sequencer at {@code maxWritten + 1}, so anything that lands afterwards would be a second
     * value at a position the sequencer is about to hand out again.
     *
     * @return {@code {maxWritten, maxContiguous}}
     */
    long[] seal(long newEpoch);

    // ---- liveness ----------------------------------------------------------------------------

    /**
     * Whether this unit is the one that should be publishing commit marks. Under Raft that is the
     * group's ready leader; an engine with a single server per set is always its own leader.
     */
    boolean isLeaderReady();

    boolean isLeader();

    @Override
    void close() throws IOException;
}
