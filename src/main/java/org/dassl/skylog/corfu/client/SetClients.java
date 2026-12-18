package org.dassl.skylog.corfu.client;

import org.dassl.skylog.corfu.layout.Layout;
import org.dassl.skylog.corfu.layout.ReplicaSet;

/**
 * Builds the write connection for a replica set.
 *
 * <p>The single place that decides which transport a set speaks, so the appender, the reader's
 * hole fill and the admin's seal all get the right client without any of them having to know how
 * that decision is made -- or that there is a decision at all.
 *
 * <p>It comes from the layout rather than from client configuration, which is what lets the
 * benchmark harness stay untouched: a client already reads the layout to find its sets, and the
 * engine rides along with it.
 */
public final class SetClients {

    private SetClients() {}

    public static SetClient newClient(String streamId, int shardId, ReplicaSet set,
                                      Layout.Engine engine) {
        // A switch and not a ternary: a ternary defaults every unrecognised engine to Ratis, so
        // adding one and forgetting this line would not fail -- it would quietly send that
        // engine's appends down a transport its servers do not speak.
        switch (engine) {
            case OBJECT:
            case PRIMARY_BACKUP:
                // Both address the set through its one writable server over plain gRPC. Under
                // PRIMARY_BACKUP that server is the primary, which fans out to the backups itself;
                // the client neither knows nor needs to.
                return new GrpcSetClient(streamId, shardId, set);
            case RAFT:
                return new RaftSetClient(streamId, shardId, set);
            default:
                throw new IllegalArgumentException("no client for engine " + engine);
        }
    }

    /** For the layout in hand, which is how every caller actually has it. */
    public static SetClient newClient(String streamId, int shardId, ReplicaSet set, Layout layout) {
        return newClient(streamId, shardId, set, layout.engine());
    }
}
