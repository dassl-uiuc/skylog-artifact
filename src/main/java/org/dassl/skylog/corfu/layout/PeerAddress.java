package org.dassl.skylog.corfu.layout;

import java.util.Objects;

/**
 * One Corfu storage node.
 *
 * <p>Each node runs two listeners: a Ratis peer (intra-set replication and the append path) and
 * a gRPC StorageUnit service (range reads, seal, state, commit marks). Both are named here
 * rather than derived from one another by a port offset, because a silent off-by-one in a
 * derived port produces a connection failure on the cluster that looks like a network problem.
 */
public final class PeerAddress {

    private final String id;      // stable Ratis peer id, e.g. "cloud1-0"
    private final String host;
    private final int raftPort;
    private final int grpcPort;

    public PeerAddress(String id, String host, int raftPort, int grpcPort) {
        this.id = Objects.requireNonNull(id, "id");
        this.host = Objects.requireNonNull(host, "host");
        this.raftPort = raftPort;
        this.grpcPort = grpcPort;
    }

    /** Parses {@code id@host:raftPort:grpcPort}, the form used on the command line. */
    public static PeerAddress parse(String spec) {
        int at = spec.indexOf('@');
        if (at < 0) {
            throw new IllegalArgumentException("expected id@host:raftPort:grpcPort, got: " + spec);
        }
        String id = spec.substring(0, at);
        String[] parts = spec.substring(at + 1).split(":");
        if (parts.length != 3) {
            throw new IllegalArgumentException("expected id@host:raftPort:grpcPort, got: " + spec);
        }
        return new PeerAddress(id, parts[0],
                Integer.parseInt(parts[1]), Integer.parseInt(parts[2]));
    }

    public String id() {
        return id;
    }

    public String host() {
        return host;
    }

    public int raftPort() {
        return raftPort;
    }

    public int grpcPort() {
        return grpcPort;
    }

    public String raftEndpoint() {
        return host + ":" + raftPort;
    }

    public String grpcEndpoint() {
        return host + ":" + grpcPort;
    }

    @Override
    public String toString() {
        return id + "@" + host + ":" + raftPort + ":" + grpcPort;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PeerAddress)) {
            return false;
        }
        PeerAddress other = (PeerAddress) o;
        return raftPort == other.raftPort && grpcPort == other.grpcPort
                && id.equals(other.id) && host.equals(other.host);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, host, raftPort, grpcPort);
    }
}
