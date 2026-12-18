package org.dassl.skylog.corfu.server;

import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Wakes readers when the readable bound moves, instead of making them ask.
 *
 * <p>Kafka's equivalent is the fetch purgatory: a fetch that cannot be satisfied is parked, and
 * appending to the log completes it the moment the high watermark passes what it was waiting for.
 * The broker never polls on a reader's behalf.
 *
 * <p>{@link StorageService} used to sleep 2 ms and re-check. That is a latency floor Kafka does not
 * have -- a record that becomes readable just after a check waits out the rest of the tick before
 * anyone notices -- and it burns a gRPC thread doing nothing. Both matter for a comparison whose
 * whole point is that the two read paths cost the same.
 *
 * <p>A single lock and condition rather than per-waiter state: every reader of a set is waiting on
 * the same thing (the readable bound advancing), so one signal serves all of them and there is
 * nothing to key. Signalling holds the lock only long enough to flip a counter, so it stays off
 * the append path's critical section.
 */
public final class ReadableWatch {

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition advanced = lock.newCondition();

    /**
     * Bumped on every advance. A waiter reads it before checking the log, so an advance landing
     * between its check and its wait is not missed -- the classic lost-wakeup, which here would
     * strand a reader for its whole poll budget.
     */
    private long generation;

    /** The generation to compare against after a fruitless read. */
    public long generation() {
        lock.lock();
        try {
            return generation;
        } finally {
            lock.unlock();
        }
    }

    /** Called wherever the readable bound moves: a local commit, or a commit mark arriving. */
    public void signal() {
        lock.lock();
        try {
            generation++;
            advanced.signalAll();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Waits until the bound moves past {@code seenGeneration} or the budget runs out.
     *
     * @param seenGeneration the value read before the caller's last look at the log
     * @return false if the budget expired with no advance
     */
    public boolean await(long seenGeneration, long budgetNanos) throws InterruptedException {
        lock.lock();
        try {
            long remaining = budgetNanos;
            while (generation == seenGeneration && remaining > 0) {
                remaining = advanced.awaitNanos(remaining);
            }
            return generation != seenGeneration;
        } finally {
            lock.unlock();
        }
    }
}
