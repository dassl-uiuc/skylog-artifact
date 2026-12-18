#!/usr/bin/env python3
"""Recompute e2elatency_distribution_<cloud>.csv (percentiles 1..99) from the raw
latency_results_<cloud>.csv samples written by E2ELatencyServer.

E2ELatencyServer only writes its histograms once, when the first consumer disconnects, so
a consumer started later (the post-move cloud3 consumer in Fig 8) never gets one.
Server-written files are kept as e2elatency_distribution_<cloud>_server.csv.

Post-move window (cloud3). After the move the migrated reader resumes from its checkpoint
and first catches up on the records appended while the move ran (SkyLog reads them remotely
until the Type D record, then locally). Fig 8(b) reports the latency after the migration, so
the samples until the reader has caught up -- its first sample within 2x its steady-state
median (the median of the second half of its post-move samples) -- are left out. The same
rule applies to both systems (the baseline has no D record: from its first sample).

Warm-up (cloud1, cloud2). Samples sent in the first E2E_WARMUP_SEC (default 10 s) after the
producer started (events.csv: producer_start) are dropped, as MC-Corfu's run does
(CORFU_WARMUP_SEC=10, Fig 10). In Fig 8 the mirror consumer samples only the ~30 s before the
move, so without this the few samples taken while the pipeline starts (100-300 ms) set its p99.

Usage: e2e_dist.py <run dir>
"""
import csv, datetime, glob, math, os, re, sys

d = sys.argv[1]
WARMUP_MS = float(os.environ.get('E2E_WARMUP_SEC', '10')) * 1000


def caught_up_threshold(vals):
    """A post-move sample counts as caught up within 2x the steady-state median (ms)."""
    tail = sorted(vals[len(vals) // 2:])
    return 2 * tail[len(tail) // 2] if tail else float('inf')


def producer_start_ms(run_dir):
    try:
        with open(os.path.join(run_dir, 'events.csv')) as fh:
            for r in csv.DictReader(fh):
                if r.get('event') == 'producer_start':
                    return int(r['epoch_ms'])
    except (OSError, ValueError):
        pass
    return None


P_START = producer_start_ms(d)


def write_dist(vals, out):
    vals = sorted(vals)
    with open(out, 'w') as fh:
        fh.write('Percentile,LatencyMs\n')
        for p in range(1, 100):
            idx = max(0, math.ceil(p / 100 * len(vals)) - 1)   # nearest rank
            fh.write(f'{p},{vals[idx]:.1f}\n')


def d_record_epoch_ms(run_dir, cloud, ref_epoch_ms):
    """Epoch ms (UTC) at which the <cloud> consumer handled its first Type D record, or None."""
    for log in sorted(glob.glob(os.path.join(run_dir, f'{cloud}_sky_consumer_*.log'))):
        with open(log, errors='replace') as fh:
            for line in fh:
                if 'Handling Type D record' in line:
                    m = re.match(r'(\d\d):(\d\d):(\d\d)\.(\d\d\d)', line)
                    if not m:
                        continue
                    ref = datetime.datetime.fromtimestamp(ref_epoch_ms / 1000, datetime.timezone.utc)
                    t = ref.replace(hour=int(m[1]), minute=int(m[2]), second=int(m[3]),
                                    microsecond=int(m[4]) * 1000)
                    # the log line can fall on the other side of midnight from ref
                    best = min((t + datetime.timedelta(days=k) for k in (-1, 0, 1)),
                               key=lambda x: abs(x.timestamp() * 1000 - ref_epoch_ms))
                    return int(best.timestamp() * 1000)
    return None


for raw in sorted(glob.glob(os.path.join(d, 'latency_results_*.csv'))):
    cloud = os.path.basename(raw)[len('latency_results_'):-len('.csv')]
    samples = []   # (receiveTime ms, e2e ms)
    with open(raw) as fh:
        for r in csv.DictReader(fh):
            try:
                if cloud != 'cloud3' and P_START is not None and int(r['sendTime']) < P_START + WARMUP_MS:
                    continue
                e2e = float(r['e2eLatencyMs'])
                if e2e < 0:   # the reader's one-way estimate exceeded the round trip: no latency
                    continue
                samples.append((int(r['receiveTime']), e2e))
            except (KeyError, ValueError):
                pass
    if not samples:
        print(f"  {cloud}: no samples")
        continue
    out = os.path.join(d, f'e2elatency_distribution_{cloud}.csv')
    if os.path.exists(out) and not os.path.exists(out[:-4] + '_server.csv'):
        os.rename(out, out[:-4] + '_server.csv')
    vals = [v for _, v in samples]

    if cloud == 'cloud3':
        t_d = d_record_epoch_ms(d, cloud, samples[0][0])
        if t_d is not None:
            # After the D record the consumer reads the c3 log locally, but first drains the
            # backlog it accumulated while reading remotely (latencies falling from tens of
            # seconds). The window starts once it is caught up (caught_up_threshold).
            post = [(t, v) for t, v in samples if t >= t_d]
            thr = caught_up_threshold([v for _, v in post])
            first = next((i for i, (_, v) in enumerate(post) if v <= thr), len(post))
            kept = [v for _, v in post[first:]]
            start = samples[0][0]
            t_c = post[first][0] if first < len(post) else None
            msg = (f"cloud3 consumer reached the c3 log (Type D) {(t_d - start) / 1000:.1f} s after its "
                   f"first sample" + (f" and caught up (e2e <= {thr:.0f} ms) {(t_c - start) / 1000:.1f} s after it"
                                      if t_c else ", but never caught up") +
                   f"; dropped {len(samples) - len(kept)} catch-up samples, kept {len(kept)}")
            print(f"  {msg}")
            if kept:
                vals = kept
            else:
                print("  WARNING: no cloud3 samples after the D record (run too short?); keeping all")
        else:
            # Baseline (no D record: the migrated consumer keeps reading the old mirror
            # remotely). It too starts by draining the backlog that built up while it was being
            # moved; the same rule applies.
            thr = caught_up_threshold(vals)
            first = next((i for i, (_, v) in enumerate(samples) if v <= thr), len(samples))
            t_c = samples[first][0] if first < len(samples) else None
            if first < len(samples):
                vals = [v for _, v in samples[first:]]
            msg = (f"cloud3 consumer (no D record) caught up (e2e <= {thr:.0f} ms) "
                   + (f"{(t_c - samples[0][0]) / 1000:.1f} s after its first sample" if t_c else "never")
                   + f"; dropped {first} catch-up samples, kept {len(vals)}")
            print(f"  {msg}")
    write_dist(vals, out)
    print(f"  {cloud}: {len(vals)} samples -> {os.path.basename(out)}")
