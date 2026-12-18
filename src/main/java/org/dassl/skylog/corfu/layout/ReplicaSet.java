package org.dassl.skylog.corfu.layout;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

/**
 * One cloud's replica set: a single Ratis group holding a copy of the log.
 *
 * <p>The set is the unit of the cross-cloud chain. A client writes the home set, waits, then
 * writes the mirror set; replication *within* a set is Raft's problem, not the client's.
 */
public final class ReplicaSet {

    public enum Role {
        /** Accepts appends first, and hosts the sequencer. */
        HOME,
        /** Second link in the chain, and therefore the authoritative chain tail for reads. */
        MIRROR
    }

    private final String name;             // matches the harness's cloud names: cloud1, cloud3
    private final Role role;
    private final long startPosition;      // first position this set can hold; > 0 after a dup
    private final String sequencerEndpoint;
    private final List<PeerAddress> peers;

    public ReplicaSet(String name, Role role, long startPosition,
                      String sequencerEndpoint, List<PeerAddress> peers) {
        if (peers == null || peers.isEmpty()) {
            throw new IllegalArgumentException("replica set " + name + " has no peers");
        }
        this.name = name;
        this.role = role;
        this.startPosition = startPosition;
        this.sequencerEndpoint = sequencerEndpoint;
        this.peers = List.copyOf(peers);
    }

    /** Returns a copy of this set in a different role, used by move. */
    public ReplicaSet withRole(Role newRole) {
        return new ReplicaSet(name, newRole, startPosition, sequencerEndpoint, peers);
    }

    /** Returns a copy of this set starting at a different position, used by dup. */
    public ReplicaSet withStartPosition(long newStart) {
        return new ReplicaSet(name, role, newStart, sequencerEndpoint, peers);
    }

    /**
     * The sequencer process running in this cloud. Every cloud has one; only the home set's is
     * active, which is what makes a move a pure role swap with no extra coordination.
     */
    public String sequencerEndpoint() {
        return sequencerEndpoint;
    }

    public String name() {
        return name;
    }

    public Role role() {
        return role;
    }

    /**
     * Positions below this predate the set (it joined mid-log via {@code dup}) and must be read
     * from a set that has them. Reads below it return ERR_NOT_IN_SET rather than a false hole.
     */
    public long startPosition() {
        return startPosition;
    }

    public List<PeerAddress> peers() {
        return peers;
    }

    public PeerAddress peer(String id) {
        return peers.stream().filter(p -> p.id().equals(id)).findFirst().orElse(null);
    }

    /**
     * Stable group id derived from the names, so every peer computes the same one without
     * coordination and a restart cannot invent a new group.
     */
    public UUID raftGroupUuid(String streamId, int shardId) {
        String seed = "corfu/" + streamId + "/" + shardId + "/" + name;
        return UUID.nameUUIDFromBytes(seed.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public String toString() {
        return name + "[" + role + " from=" + startPosition + " peers=" + peers + "]";
    }
}
