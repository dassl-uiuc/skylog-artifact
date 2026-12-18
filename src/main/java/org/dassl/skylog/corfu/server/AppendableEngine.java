package org.dassl.skylog.corfu.server;

import java.util.concurrent.CompletableFuture;

import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;

/**
 * A storage engine that answers writes directly, rather than through a replicated log.
 *
 * <p>{@link StorageEngine} deliberately has no append method: under Ratis a write is not a call
 * into the engine at all but a command in the Raft log, applied by the state machine when
 * consensus puts it there. The other two engines have no such log, so a client's write arrives as
 * an ordinary RPC and is handed straight to them -- which is what this interface names.
 *
 * <p>It exists so {@link AppendService} can serve either without knowing which: the object engine
 * buffers into a batch and uploads it, the primary-backup engine writes locally and fans out to
 * its backups, and both present the same thing to the wire -- a future that completes when the
 * record is durable, carrying the set's answer.
 */
public interface AppendableEngine extends StorageEngine {

    /**
     * Accepts one record, completing once it is durable or once it is refused.
     *
     * <p>Never completes exceptionally for an outcome the server has an opinion about: a sealed
     * epoch and a write-once collision come back as a status in the result, because the client has
     * to be able to tell those from a lost connection.
     */
    CompletableFuture<AppendResult> append(Entry entry);
}
