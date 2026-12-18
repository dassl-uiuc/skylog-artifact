#!/usr/bin/env python3
"""Quick per-run summaries printed at the end of each experiment (python3 stdlib only).

  summarize.py e2e    <run dir>    p50/p90/p99 of every e2elatency_distribution_*.csv
  summarize.py tput   <run dir>    producer median throughput and longest stall
  summarize.py events <events.csv> reconfiguration/failure timeline, relative to the first event
  summarize.py rate   <timeseries.csv> <RATE>   fig09 steady throughput, as a load hint for fig11
  summarize.py functional <run dir> <cloud>...  basic test: every reader got every record, in order

The figures themselves come from artifact/plots/; these are only sanity checks.
"""
import csv, glob, os, re, statistics, sys


def e2e(run_dir):
    for f in sorted(glob.glob(os.path.join(run_dir, 'e2elatency_distribution_*.csv'))):
        rows = []
        with open(f) as fh:
            for r in csv.DictReader(fh):
                try:
                    rows.append((float(r['Percentile']), float(r['LatencyMs'])))
                except (KeyError, ValueError):
                    pass
        if not rows:
            print(f" {os.path.basename(f)}: empty")
            continue
        at = lambda p: min(rows, key=lambda x: abs(x[0] - p))[1]
        print(f" {os.path.basename(f)}: p50={at(50):.1f} ms  p90={at(90):.1f} ms  p99={at(99):.1f} ms")


def tput(run_dir):
    for f in sorted(glob.glob(os.path.join(run_dir, 'sky_producer_*_timeseries.csv'))):
        ts = []
        with open(f) as fh:
            for r in csv.DictReader(fh):
                try:
                    ts.append((float(r['opsPerSec']), float(r['mbPerSec'])))
                except (KeyError, ValueError):
                    pass
        if len(ts) < 5:
            print(f" {os.path.basename(f)}: too few samples")
            continue
        med = statistics.median(x[0] for x in ts)
        longest = cur = 0
        for ops, _ in ts:
            cur = cur + 1 if ops < 0.1 * med else 0
            longest = max(longest, cur)
        mb = statistics.median(x[1] for x in ts)
        print(f" {os.path.basename(f)}: median {med:.0f} ops/s ({mb:.1f} MB/s), "
              f"longest stall {longest} s (<10% of median)")


def events(path):
    with open(path) as fh:
        rows = list(csv.DictReader(fh))
    t0 = int(rows[0]['epoch_ms']) if rows else 0
    print(" events (control-host clock):")
    for r in rows:
        print(f"   +{(int(r['epoch_ms']) - t0) / 1000:7.2f}s  {r['event']}  {r.get('note', '')}")


def rate(path, offered):
    with open(path) as fh:
        v = [float(r['opsPerSec']) for r in csv.DictReader(fh) if r.get('opsPerSec')]
    if v:
        print(f">>> fig09/fuzzy steady throughput: median {statistics.median(v):.0f} ops/s "
              f"(RATE={offered}; set RATE to that value to offer Corfu the same load as CIEL)")


def functional(run_dir, *clouds):
    """PASS iff every reader read exactly the records the producer appended, with no error
    record and none out of order or duplicated. Writes functional.txt; exit 1 on FAIL."""
    lines, ok = [], True

    def check(cond, text):
        nonlocal ok
        ok &= cond
        lines.append(f"  [{'ok' if cond else 'FAIL'}] {text}")

    produced = 0
    for f in glob.glob(os.path.join(run_dir, 'sky_producer_*.log')):
        m = re.search(r'Completed ([\d,]+) ops', open(f, errors='replace').read())
        produced += int(m.group(1).replace(',', '')) if m else 0
    check(produced > 0, f"producer appended {produced:,} records to the stream on cloud1")
    for cloud in clouds:
        logs = glob.glob(os.path.join(run_dir, f'{cloud}_sky_consumer_*.log'))
        text = open(logs[0], errors='replace').read() if logs else ''
        tot = re.search(r'Total Messages: ([\d,]+)', text)
        err = re.search(r'Error records: (\d+)', text)
        ooo = re.search(r'Out-of-order records: (\d+)', text)
        if not (tot and err and ooo):
            check(False, f"reader on {cloud}: no final report (did not finish)")
            continue
        n = int(tot.group(1).replace(',', ''))
        check(n == produced and err.group(1) == '0' and ooo.group(1) == '0',
              f"reader on {cloud} read {n:,} records; error records {err.group(1)}, "
              f"out of order or duplicated {ooo.group(1)}")
    lines.insert(0, f"FUNCTIONAL TEST: {'PASS' if ok else 'FAIL'}")
    out = '\n'.join(lines)
    print(out)
    with open(os.path.join(run_dir, 'functional.txt'), 'w') as fh:
        fh.write(out + '\n')
    sys.exit(0 if ok else 1)


if __name__ == '__main__':
    cmds = {'e2e': e2e, 'tput': tput, 'events': events, 'rate': rate, 'functional': functional}
    if len(sys.argv) < 3 or sys.argv[1] not in cmds:
        sys.exit(__doc__)
    cmds[sys.argv[1]](*sys.argv[2:])
