package org.dassl.skylog.client;

import java.util.concurrent.atomic.AtomicLong;

public class ClientSequencer {
    private final AtomicLong seq;

    public ClientSequencer() {
        this.seq = new AtomicLong(0);
    }

    public long next() {
        return seq.incrementAndGet();
    }
}
