package org.dassl.skylog.corfu.store;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * An {@link ObjectStore} in a hash map, so the engine above it can be tested without a cloud.
 *
 * <p>Lives in main rather than test scope because it is also the {@code memory} backend a server
 * can be started with, which is how the object engine is smoke-tested end to end without
 * credentials.
 *
 * <p>Backed by a sorted map so {@link #list} returns keys in the same lexicographic order a real
 * bucket does -- recovery depends on that order being position order, and a fake that returned
 * insertion order would hide a bug in the key format.
 *
 * <p>An optional artificial delay lets a test exercise the batching engine's timing without
 * waiting on a real PUT.
 */
public final class InMemoryObjectStore implements ObjectStore {

    private final ConcurrentSkipListMap<String, byte[]> objects = new ConcurrentSkipListMap<>();
    private final AtomicLong puts = new AtomicLong();
    private final AtomicLong gets = new AtomicLong();
    private final long putDelayMillis;

    public InMemoryObjectStore() {
        this(0);
    }

    public InMemoryObjectStore(long putDelayMillis) {
        this.putDelayMillis = putDelayMillis;
    }

    @Override
    public void put(String key, byte[] body) throws IOException {
        if (putDelayMillis > 0) {
            try {
                Thread.sleep(putDelayMillis);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while writing " + key, e);
            }
        }
        // Copied: the caller owns its buffer and may reuse it.
        objects.put(key, body.clone());
        puts.incrementAndGet();
    }

    @Override
    public byte[] get(String key) throws IOException {
        byte[] body = objects.get(key);
        if (body == null) {
            throw new IOException("no such object: " + key);
        }
        gets.incrementAndGet();
        return body.clone();
    }

    @Override
    public byte[] getRange(String key, long offset, int length) throws IOException {
        byte[] body = objects.get(key);
        if (body == null) {
            throw new IOException("no such object: " + key);
        }
        if (offset < 0 || offset > body.length) {
            throw new IOException("range " + offset + "+" + length + " outside " + key
                    + " (" + body.length + " bytes)");
        }
        gets.incrementAndGet();
        int end = (int) Math.min(body.length, offset + length);
        return Arrays.copyOfRange(body, (int) offset, end);
    }

    @Override
    public List<String> list(String prefix) {
        List<String> keys = new ArrayList<>();
        for (Map.Entry<String, byte[]> e : objects.tailMap(prefix).entrySet()) {
            if (!e.getKey().startsWith(prefix)) {
                break;   // sorted, so the first miss ends the run
            }
            keys.add(e.getKey());
        }
        return keys;
    }

    @Override
    public void delete(String key) {
        objects.remove(key);
    }

    @Override
    public void close() {
        objects.clear();
    }

    // ---- test observation ------------------------------------------------------------------

    /** How many objects were written. A batching test asserts on this, not on record count. */
    public long putCount() {
        return puts.get();
    }

    public long getCount() {
        return gets.get();
    }

    public int objectCount() {
        return objects.size();
    }

    /** Total stored bytes, for checking that framing overhead stays sane. */
    public long byteCount() {
        long total = 0;
        for (byte[] body : objects.values()) {
            total += body.length;
        }
        return total;
    }
}
