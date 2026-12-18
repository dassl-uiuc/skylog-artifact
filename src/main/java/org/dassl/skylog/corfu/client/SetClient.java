package org.dassl.skylog.corfu.client;

import java.util.concurrent.CompletableFuture;

import org.dassl.skylog.corfu.proto.AppendResult;
import org.dassl.skylog.corfu.proto.Entry;
import org.dassl.skylog.corfu.proto.SealResult;

/**
 * A write connection to one replica set, whichever storage engine is behind it.
 *
 * <p>A set is addressed as a single storage unit -- the client writes to the set, not to a replica
 * within it. Under Raft that means a {@code RaftClient} covering the group; under an
 * object-storage engine it is a gRPC channel to that set's one server.
 *
 * <p>An append answers with the whole {@link AppendResult} rather than just its status, because
 * the caller needs two other things from it: the winning writer's identity when a write-once
 * collision was its own earlier attempt landing twice, and the commit mark, which rides back on
 * every reply and is how a client learns how far the log is globally durable.
 *
 * <p>Errors are returned, not thrown, wherever the server had an opinion: a sealed epoch and a
 * write-once collision are expected outcomes on this path and callers must be able to tell them
 * apart from a transport failure. A genuinely failed connection completes the future
 * exceptionally, and {@code CorfuAppender} turns that into a sentinel rather than letting it
 * escape -- {@code SkyLogProducer} catches only {@code RuntimeException}, so a checked exception
 * reaching it would kill a producer thread for the rest of the run.
 */
public interface SetClient extends AutoCloseable {

    /**
     * Writes one entry to this set.
     *
     * @return the set's answer: OK, or why it refused, plus the commit mark
     */
    CompletableFuture<AppendResult> append(Entry entry);

    /**
     * Writes several entries in one call, answering with one result per entry, in order.
     *
     * <p>Defaults to issuing them individually, which is what an engine with no batched wire form
     * does and what keeps this optional. A client that batches gets the round trips it saved; one
     * that does not sees no difference.
     */
    default CompletableFuture<java.util.List<AppendResult>> appendAll(
            java.util.List<Entry> entries) {
        java.util.List<CompletableFuture<AppendResult>> each =
                new java.util.ArrayList<>(entries.size());
        for (Entry e : entries) {
            each.add(append(e));
        }
        return CompletableFuture.allOf(each.toArray(new CompletableFuture[0]))
                .thenApply(ignored -> {
                    java.util.List<AppendResult> out = new java.util.ArrayList<>(each.size());
                    for (CompletableFuture<AppendResult> f : each) {
                        out.add(f.join());
                    }
                    return out;
                });
    }

    /**
     * Shuts this set out of every epoch below {@code newEpoch} and reports its final marks.
     *
     * <p>Only the admin calls this. The returned marks must account for everything this set had
     * accepted when the seal landed, because {@code CorfuAdmin} activates the next epoch's
     * sequencer just past them.
     */
    CompletableFuture<SealResult> seal(long newEpoch);

    @Override
    void close();
}
