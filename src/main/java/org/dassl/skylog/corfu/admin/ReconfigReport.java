package org.dassl.skylog.corfu.admin;

import java.io.File;
import java.io.FileWriter;
import java.io.IOException;
import java.io.PrintWriter;

/**
 * Phase timestamps for one reconfiguration.
 *
 * <p>The interesting quantity is where the stall goes. Appends block for the whole window --
 * sealing every replica, waiting for in-flight commits to settle, collecting tails, activating the
 * sequencer, installing the layout -- and each of those is a separate WAN round trip from the
 * admin node. Recording them separately is what turns "reconfiguration costs 300ms" into an
 * explanation.
 *
 * <p>The client-side view needs no new instrumentation: the stall already shows up in the
 * producer's latency histogram and the per-second consumer CSVs, exactly as
 * the SkyLog experiments (artifact/experiments/fig09) measure it for SkyLog.
 */
public final class ReconfigReport {

    private static final String HEADER =
            "op,startedAtMillis,startedAt,oldEpoch,newEpoch,recoveredTail,sealMs,activateMs,installMs,totalMs";

    private final String op;
    private final long oldEpoch;
    private final long newEpoch;

    long startedAt;
    long sealedAt;
    long activatedAt;
    long installedAt;
    long recoveredTail;

    ReconfigReport(String op, long oldEpoch, long newEpoch) {
        this.op = op;
        this.oldEpoch = oldEpoch;
        this.newEpoch = newEpoch;
    }

    public String op() {
        return op;
    }

    public long oldEpoch() {
        return oldEpoch;
    }

    public long newEpoch() {
        return newEpoch;
    }

    /** Wall clock at which the reconfiguration began; pairs with the producer's series. */
    public long startedAtMillis() {
        return startedAt;
    }

    public long recoveredTail() {
        return recoveredTail;
    }

    /**
     * Time for every set to seal. One Raft command per set, issued in parallel, so this is about
     * one WAN round trip rather than one per replica -- and it includes no waiting for in-flight
     * writes, because ordering the seal in the log already accounted for them.
     */
    public long sealMs() {
        return sealedAt - startedAt;
    }

    public long activateMs() {
        return activatedAt - sealedAt;
    }

    public long installMs() {
        return installedAt - activatedAt;
    }

    /** The whole window during which appends are refused. */
    public long totalMs() {
        return installedAt - startedAt;
    }

    /** Appends a row, writing the header first if the file is new. */
    public void appendTo(File csv) throws IOException {
        boolean fresh = !csv.exists() || csv.length() == 0;
        try (PrintWriter out = new PrintWriter(new FileWriter(csv, true))) {
            if (fresh) {
                out.println(HEADER);
            }
            // Absolute start as well as durations: without it the stall cannot be lined up
            // against the producer's throughput series, which is the whole point of measuring a
            // reconfiguration under load.
            out.printf("%s,%d,%s,%d,%d,%d,%d,%d,%d,%d%n",
                    op, startedAt,
                    java.time.Instant.ofEpochMilli(startedAt)
                            .atZone(java.time.ZoneId.systemDefault())
                            .toLocalTime()
                            .format(java.time.format.DateTimeFormatter.ofPattern("HH:mm:ss.SSS")),
                    oldEpoch, newEpoch, recoveredTail,
                    sealMs(), activateMs(), installMs(), totalMs());
        }
    }

    @Override
    public String toString() {
        return String.format(
                "%s: epoch %d -> %d, tail=%d, seal=%dms activate=%dms install=%dms total=%dms "
                        + "(started %s)",
                op, oldEpoch, newEpoch, recoveredTail,
                sealMs(), activateMs(), installMs(), totalMs(),
                java.time.Instant.ofEpochMilli(startedAt));
    }
}
