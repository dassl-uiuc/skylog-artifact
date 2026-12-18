package org.dassl.skylog.corfu.layout;

/**
 * Where a client gets the current layout, and how it re-reads after being told its epoch is stale.
 *
 * <p>Discovery is deliberately lazy: a client finds out the layout changed because a replica or
 * the sequencer rejects its epoch, and only then re-reads. That is how Corfu itself works -- a
 * client learns the projection moved when a storage unit refuses its request -- and it avoids
 * having to keep a watch correct as a second source of truth alongside the epoch check that is
 * already authoritative.
 */
public interface LayoutSource extends AutoCloseable {

    /** The layout this client is currently operating under. Never null. */
    Layout current();

    /**
     * Re-reads the layout, returning whatever is now current. Callers should compare epochs to
     * decide whether anything actually changed.
     */
    Layout refresh();

    @Override
    default void close() {}
}
