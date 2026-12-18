package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.util.List;

/**
 * The bytes behind one replica set, in a cloud object store.
 *
 * <p>Deliberately small. A Corfu storage unit needs to write an object, read one back, and -- only
 * when rebuilding its index -- find out what it wrote; nothing here is a general-purpose bucket
 * API, and everything on the append path is a single {@link #put}.
 *
 * <p>Operations are synchronous. Both SDKs are used through their blocking clients on a dedicated
 * executor, which keeps the two backends the same shape and keeps their async stacks off the
 * measured path; the batching engine above is where concurrency is arranged.
 */
public interface ObjectStore extends AutoCloseable {

    /**
     * Writes an object, returning when it is durable.
     *
     * <p>This is the append path's cost, and the whole reason an ack means what it means here: the
     * engine does not acknowledge the records inside {@code body} until this returns.
     *
     * <p>Overwriting an existing key must not be relied on for correctness -- keys are derived
     * from positions the set already claimed, so a collision means a bug, not contention.
     */
    void put(String key, byte[] body) throws IOException;

    /** Reads a whole object. Cold path: everything the benchmark reads comes from the tail cache. */
    byte[] get(String key) throws IOException;

    /**
     * Reads part of an object.
     *
     * <p>A batch object holds many records, so serving one position should not pull the whole
     * thing across. Both S3 and Azure Blob do this natively with a range header.
     */
    byte[] getRange(String key, long offset, int length) throws IOException;

    /**
     * Lists keys under a prefix, in lexicographic order.
     *
     * <p>Recovery only, never on the data path. Keys are zero-padded so this order is also
     * position order.
     */
    List<String> list(String prefix) throws IOException;

    /** Removes an object. Used to clear a set's prefix between benchmark runs. */
    void delete(String key) throws IOException;

    @Override
    void close();
}
