package org.dassl.skylog.corfu.layout;

/**
 * A layout that never changes.
 *
 * <p>Used by tests and by single-set runs where there is no reconfiguration to discover. Because
 * {@link #refresh()} returns the same epoch, a client that hits a stale-epoch rejection against
 * this source will exhaust its retry budget rather than spin forever waiting for a new layout
 * that is never coming.
 */
public final class StaticLayoutSource implements LayoutSource {

    private final Layout layout;

    public StaticLayoutSource(Layout layout) {
        this.layout = layout;
    }

    @Override
    public Layout current() {
        return layout;
    }

    @Override
    public Layout refresh() {
        return layout;
    }
}
