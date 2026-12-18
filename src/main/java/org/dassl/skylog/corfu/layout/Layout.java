package org.dassl.skylog.corfu.layout;

import java.util.List;

/**
 * Corfu's projection: which replica sets hold the log, in chain order, at a given epoch.
 *
 * <p>Immutable. Reconfiguration installs a new {@code Layout} at {@code epoch + 1} rather than
 * mutating this one, which is what makes the seal protocol safe: a replica rejects any write
 * carrying an epoch below the highest it has been sealed to, so a client running on a stale
 * layout cannot write into the new configuration.
 *
 * <p>Sets are ordered: index 0 is the head of the cross-cloud chain, the last is the tail. With
 * the two sets this deployment uses that is simply home, then mirror.
 */
public final class Layout {

    /**
     * How the sets in this layout keep their bytes, and therefore how a client writes to them.
     *
     * <p>Carried on the layout rather than configured per client, so the benchmark harness needs
     * no new option: a client reads the layout it was going to read anyway and binds accordingly.
     * One value for the whole layout, not per set -- a chain with one Raft set and one bucket set
     * is not something worth being able to express.
     */
    public enum Engine {
        /** Each set is a Raft group; the log holds the data. Appends ride Ratis. */
        RAFT,
        /** Each set is one server fronting one bucket. Appends are gRPC. */
        OBJECT,
        /**
         * Each set is a primary with two backups it writes to synchronously. Appends are gRPC.
         *
         * <p>Same durability bar as {@link #RAFT} -- the record is in three page caches before it
         * is acknowledged -- with the consensus machinery removed. The primary is fixed by the
         * layout rather than elected, which is what makes the comparison between the two clean:
         * the protocol above the set is identical, so the difference is Ratis.
         */
        PRIMARY_BACKUP
    }

    private final long epoch;
    private final Engine engine;
    private final List<ReplicaSet> sets;

    public Layout(long epoch, List<ReplicaSet> sets) {
        this(epoch, Engine.RAFT, sets);
    }

    public Layout(long epoch, Engine engine, List<ReplicaSet> sets) {
        if (sets == null || sets.isEmpty()) {
            throw new IllegalArgumentException("layout has no replica sets");
        }
        this.epoch = epoch;
        this.engine = engine == null ? Engine.RAFT : engine;
        this.sets = List.copyOf(sets);
    }

    /** Returns this layout at a new epoch with new sets, used by every reconfiguration. */
    public Layout next(List<ReplicaSet> newSets) {
        return new Layout(epoch + 1, engine, newSets);
    }

    public Engine engine() {
        return engine;
    }

    public long epoch() {
        return epoch;
    }

    /**
     * The sequencer active at this epoch: the one in the home cloud. Deriving it rather than
     * storing it separately means a move cannot leave the two disagreeing.
     */
    public String sequencerEndpoint() {
        return home().sequencerEndpoint();
    }

    /** In chain order: head first, tail last. */
    public List<ReplicaSet> sets() {
        return sets;
    }

    /** Head of the chain -- where an append goes first. */
    public ReplicaSet home() {
        for (ReplicaSet s : sets) {
            if (s.role() == ReplicaSet.Role.HOME) {
                return s;
            }
        }
        return sets.get(0);
    }

    /**
     * Tail of the chain, and therefore the only set at which a read is unconditionally complete.
     * Null before a {@code dup} has added one, in which case the home set is also the tail.
     */
    public ReplicaSet mirror() {
        for (ReplicaSet s : sets) {
            if (s.role() == ReplicaSet.Role.MIRROR) {
                return s;
            }
        }
        return null;
    }

    /** The set a read is complete at, whether or not a mirror exists yet. */
    public ReplicaSet chainTail() {
        ReplicaSet m = mirror();
        return m != null ? m : home();
    }

    public ReplicaSet byName(String name) {
        for (ReplicaSet s : sets) {
            if (s.name().equals(name)) {
                return s;
            }
        }
        return null;
    }

    /**
     * Resolves the harness's {@code --cloud} argument to a set. Falls back to the home set so a
     * single-set deployment still works with the benchmark's {@code cloud1}/{@code cloud3} pair.
     */
    public ReplicaSet setForCloud(String cloud) {
        ReplicaSet s = byName(cloud);
        return s != null ? s : home();
    }

    @Override
    public String toString() {
        return "Layout{epoch=" + epoch + ", sequencer=" + sequencerEndpoint() + ", sets=" + sets + "}";
    }
}
