"""Shared parsers and plotting helpers for the SkyLog artifact figures.

Figure scripts (fig07.py ... fig13.py) read reproduced run directories
(artifact/results/figNN/...).  The latency-CDF figures (7, 8, 10) also read the
paper's percentile tables in artifact/expected/ for a side-by-side comparison.

Input formats (written by the Java benchmark clients, see
src/main/java/org/dassl/skylog/demo/, and by artifact/experiments/*/run.sh):

* ``e2elatency_distribution_<cloud>.csv``  (E2ELatencyServer)
      Percentile,LatencyMs        -- rows 1..99
* ``sky_producer_<ip>_<size>_timeseries.csv``  (SkyLogProducer)
      wallClockMillis,time,elapsedSec,totalOps,opsPerSec,mbPerSec,avgLatencyMs
* ``<cloud>_sky_consumer_<id>.log``  (SkyLogConsumer stdout, UTC)
      HH:MM:SS.mmm [1.00s] Read 698 msgs (2.73 MB total), 697.30 msgs/s, 2.72 MB/s
* ``corfu_reconfig.csv``  (CorfuCli)
      op,startedAtMillis,startedAt,oldEpoch,newEpoch,recoveredTail,sealMs,activateMs,installMs,totalMs
* ``events.csv``  (run.sh, control host clock)
      event,epoch_ms

Time handling
-------------
Consumer log lines carry only a wall-clock time of day (``HH:MM:SS.mmm``, UTC
on every node).  Every timestamp is therefore converted to "seconds since
midnight UTC".  Relative times use a +-12h wrap so runs that cross midnight
still work.

Event names in events.csv (case-insensitive; the first match wins):

=========  ==========================================================
fig09      seal | collapse | move_start | move   (move initiated)
fig11      corfu_reconfig.csv startedAtMillis, else reconfig_start | move
fig12      outage | stop_home | kill_home        (+ recover)
fig13a     dup  (+ controller_fail)
fig13b     replicator_kill | replicator_fail | kill_replicator (+ replicator_restart)
=========  ==========================================================
"""

from __future__ import annotations

import argparse
import csv
import glob
import logging
import os
import re
import shutil
import sys
from dataclasses import dataclass, field
from typing import Iterable, Optional, Sequence

import numpy as np
import pandas as pd

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
ARTIFACT = os.path.dirname(HERE)
EXPECTED = os.path.join(ARTIFACT, "expected")
RESULTS = os.path.join(ARTIFACT, "results")
DEFAULT_OUT = os.path.join(RESULTS, "plots")

DAY = 86400.0
HALF_DAY = 43200.0

# Fraction of the pre-event mean throughput below which a sample counts as
# "down" (downtime is *measured*, not a fixed constant).
DOWN_FRACTION = 0.10

# Colours as in the paper figures.
C_CIEL_HOME = "#9333ea"
C_MM_HOME = "#0d9488"
C_CIEL_MIRROR = "#6BA3E8"
C_MM_MIRROR = "orange"
C_CORFU = "#e67d7d"


# ----------------------------------------------------------------------------
# Style / figure helpers
# ----------------------------------------------------------------------------

def setup_style() -> None:
    logging.getLogger("matplotlib.font_manager").setLevel(logging.ERROR)
    plt.rcParams.update({
        "font.family": "serif",
        "font.serif": ["Times New Roman", "Times", "Nimbus Roman",
                       "Nimbus Roman No9 L", "Liberation Serif", "DejaVu Serif"],
        "mathtext.fontset": "dejavuserif",
        "font.size": 9,
        "axes.titlesize": 9,
        "axes.labelsize": 9,
        "legend.fontsize": 8,
        "xtick.labelsize": 8,
        "ytick.labelsize": 8,
        "pdf.fonttype": 42,
        "ps.fonttype": 42,
    })


def base_parser(fig: str, description: str, run_sub: str,
                paper_sub: Optional[str] = None) -> argparse.ArgumentParser:
    """Common options.  paper_sub is given only for the latency-CDF figures,
    which compare against the paper's percentile tables in artifact/expected/."""
    p = argparse.ArgumentParser(description=description,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    if paper_sub is None:
        p.add_argument("--run-dir", default=os.path.join(RESULTS, run_sub),
                       help="reproduced results directory (default: %(default)s)")
    else:
        p.add_argument("--run-dir", default=None,
                       help="reproduced results directory (e.g. artifact/results/%s); "
                            "omit to plot only the paper's numbers" % run_sub)
        p.add_argument("--paper-dir", default=os.path.join(EXPECTED, paper_sub),
                       help="paper percentile tables (default: %(default)s)")
    p.add_argument("--out", default=DEFAULT_OUT,
                   help="output directory for PDF/PNG/summary (default: %(default)s)")
    p.add_argument("--output", default=None,
                   help="clean results directory (e.g. artifact/output): figure, "
                        "<fig>.csv with the final numbers and, for CDFs, <fig>_cdf.csv; "
                        "written only for reproduced results")
    return p


PAPER = "Paper"


def rows_for(args) -> list[tuple[str, str]]:
    """[(row label, data dir)] for the CDF figures -- reproduced on top, paper below."""
    rows = []
    if args.run_dir:
        rows.append(("Reproduced", os.path.abspath(args.run_dir)))
    rows.append((PAPER, os.path.abspath(args.paper_dir)))
    return rows


def require_run_dir(path: str, fig: str, how: str) -> bool:
    """True if the reproduced run directory exists and is non-empty; else print a
    message telling the reader how to produce it."""
    if path and os.path.isdir(path) and os.listdir(path):
        return True
    sys.stdout.write(f"{fig}: no reproduced results in {path}; skipped "
                     f"(run {how} first)\n")
    return False


def make_grid(nrows: int, ncols: int, panel_w: float = 3.2, panel_h: float = 1.9,
              **kw):
    fig, axes = plt.subplots(nrows, ncols, figsize=(panel_w * ncols, panel_h * nrows),
                             squeeze=False, **kw)
    return fig, axes


def row_title(ax, text: str) -> None:
    ax.set_title(text, fontsize=9, fontweight="bold", loc="left")


def missing_panel(ax, msg: str) -> None:
    ax.text(0.5, 0.5, msg, transform=ax.transAxes, ha="center", va="center",
            fontsize=8, color="0.4", wrap=True)
    ax.set_xticks([])
    ax.set_yticks([])


def save(fig, out_dir: str, name: str) -> list[str]:
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for ext in ("pdf", "png"):
        path = os.path.join(out_dir, f"{name}.{ext}")
        fig.savefig(path, bbox_inches="tight", dpi=200 if ext == "png" else None)
        paths.append(path)
    plt.close(fig)
    return paths


_UNSET = object()


def _cell(v, nd: int = 2) -> str:
    if v is None:
        return ""
    if isinstance(v, str):
        return v
    v = float(v)
    if np.isnan(v):
        return "n/a"
    return f"{v:.{nd}f}"


class Summary:
    """Collects key numbers.

    The detailed text (diagnostic, may name files) is printed and written to
    <out>/<name>_summary.txt.  The final numbers recorded with metric() / cdf()
    are written, together with the figure, to the clean output directory
    (write(..., output=DIR)): <name>.csv (metric,reproduced,paper,unit) and,
    for CDF figures, <name>_cdf.csv (percentile table, one column per curve).
    """

    def __init__(self, name: str, title: str, claim: Optional[str] = None):
        self.name = name
        self.title = title
        self.claim = claim
        self.lines = [f"# {name}: {title}"]
        if claim:
            self.lines.append(f"Paper claim: {claim}")
        self.metrics: dict[str, dict] = {}
        self.cdfs: dict[str, pd.DataFrame] = {}

    def section(self, text: str) -> None:
        self.lines.append("")
        self.lines.append(f"[{text}]")

    def add(self, text: str) -> None:
        self.lines.append(text)

    def metric(self, name: str, reproduced=_UNSET, paper=_UNSET, unit: str = "",
               nd: int = 2) -> None:
        """Record (or update) one final number.  reproduced / paper may be a
        number (formatted with nd decimals), a string, or None (empty cell)."""
        m = self.metrics.setdefault(name, {"reproduced": "", "paper": "", "unit": unit})
        if reproduced is not _UNSET:
            m["reproduced"] = _cell(reproduced, nd)
        if paper is not _UNSET:
            m["paper"] = _cell(paper, nd)
        if unit:
            m["unit"] = unit

    def cdf(self, column: str, df: pd.DataFrame, paper: bool = False) -> None:
        """Register a plotted CDF (Percentile, LatencyMs) for <name>_cdf.csv."""
        self.cdfs[f"{column} (paper)" if paper else column] = df

    def write(self, out_dir: str, outputs: Sequence[str] = (),
              output: Optional[str] = None) -> None:
        if outputs:
            self.lines.append("")
            self.lines.extend(f"wrote {p}" for p in outputs)
        text = "\n".join(self.lines) + "\n"
        sys.stdout.write(text)
        os.makedirs(out_dir, exist_ok=True)
        with open(os.path.join(out_dir, f"{self.name}_summary.txt"), "w") as f:
            f.write(text)
        if output:
            self.write_clean(output, outputs)

    def write_clean(self, output: str, figures: Sequence[str]) -> None:
        os.makedirs(output, exist_ok=True)
        for p in figures:
            if p.endswith((".png", ".pdf")):
                shutil.copyfile(p, os.path.join(output, os.path.basename(p)))
        with open(os.path.join(output, f"{self.name}.csv"), "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["metric", "reproduced", "paper", "unit"])
            for name, m in self.metrics.items():
                w.writerow([name, m["reproduced"], m["paper"], m["unit"]])
        if self.cdfs:
            cols = [c for c in self.cdfs if not c.endswith(" (paper)")] + \
                   [c for c in self.cdfs if c.endswith(" (paper)")]
            pcts = sorted({int(p) for df in self.cdfs.values() for p in df["Percentile"]})
            lut = {c: dict(zip(self.cdfs[c]["Percentile"].astype(int),
                               self.cdfs[c]["LatencyMs"])) for c in cols}
            with open(os.path.join(output, f"{self.name}_cdf.csv"), "w", newline="") as f:
                w = csv.writer(f)
                w.writerow(["percentile"] + cols)
                for p in pcts:
                    w.writerow([p] + [f"{lut[c][p]:g}" if p in lut[c] else "" for c in cols])
        sys.stdout.write(f"final results -> {os.path.join(output, self.name)}.*\n")


def warn(msg: str) -> None:
    sys.stderr.write(f"WARNING: {msg}\n")


# ----------------------------------------------------------------------------
# Time helpers
# ----------------------------------------------------------------------------

_TOD_RE = re.compile(r"(\d{1,2}):(\d{2}):(\d{2})[.,](\d{1,3})")


def tod_seconds(text: str) -> Optional[float]:
    """'HH:MM:SS.mmm' or 'HH:MM:SS,mmm' (first occurrence) -> seconds of day."""
    m = _TOD_RE.search(text)
    if not m:
        return None
    h, mi, s, ms = m.groups()
    return int(h) * 3600 + int(mi) * 60 + int(s) + int(ms.ljust(3, "0")) / 1000.0


def epoch_ms_to_tod(ms: float) -> float:
    return (float(ms) / 1000.0) % DAY


def rel(t: float, t0: float) -> float:
    """t - t0 with a +-12h wrap (time-of-day arithmetic)."""
    d = t - t0
    if d > HALF_DAY:
        d -= DAY
    elif d < -HALF_DAY:
        d += DAY
    return d


def unwrap(tods: Iterable[float]) -> np.ndarray:
    out, add, prev = [], 0.0, None
    for t in tods:
        if prev is not None and t + add < prev - HALF_DAY:
            add += DAY
        out.append(t + add)
        prev = t + add
    return np.asarray(out, dtype=float)


# ----------------------------------------------------------------------------
# File selection
# ----------------------------------------------------------------------------

def pick_file(directory: str, patterns: Sequence[str], what: str,
              required: bool = True, exclude: Sequence[str] = ()) -> Optional[str]:
    """Return the most recently modified file matching the first pattern that hits.

    Several candidates usually mean stale files from an earlier run; we take
    the newest and warn.
    """
    for pat in patterns:
        cands = [c for c in glob.glob(os.path.join(directory, pat))
                 if not any(re.search(x, os.path.basename(c)) for x in exclude)]
        if cands:
            cands.sort(key=lambda c: (os.path.getmtime(c), os.path.getsize(c)), reverse=True)
            if len(cands) > 1:
                warn(f"{what}: {len(cands)} candidates in {directory}; using newest "
                     f"{os.path.basename(cands[0])}")
            return cands[0]
    if required:
        raise FileNotFoundError(f"{what}: none of {list(patterns)} in {directory}")
    return None


# ----------------------------------------------------------------------------
# Percentile (e2e latency distribution) files
# ----------------------------------------------------------------------------

def load_percentiles(path: str) -> pd.DataFrame:
    df = pd.read_csv(path, skipinitialspace=True)
    df.columns = df.columns.str.strip()
    df = df[["Percentile", "LatencyMs"]].apply(pd.to_numeric, errors="coerce").dropna()
    return df.sort_values("Percentile").reset_index(drop=True)


def latency_at(df: pd.DataFrame, p: float) -> float:
    row = df[df["Percentile"] == p]
    if len(row):
        return float(row["LatencyMs"].iloc[0])
    if p > df["Percentile"].max():
        return float("nan")
    return float(np.interp(p, df["Percentile"].values, df["LatencyMs"].values))


def mean_from_percentiles(df: pd.DataFrame) -> float:
    """Mean e2e latency from a percentile table.

    Each row owns the probability mass halfway to its neighbours, first/last
    rows extended to 0 and 1.
    """
    p = df["Percentile"].values.astype(float) / 100.0
    q = df["LatencyMs"].values.astype(float)
    edges = np.concatenate(([0.0], 0.5 * (p[:-1] + p[1:]), [1.0]))
    return float(np.sum(q * np.diff(edges)))


def e2e_csv(directory: str, cloud: str) -> str:
    return os.path.join(directory, f"e2elatency_distribution_{cloud}.csv")


# ----------------------------------------------------------------------------
# Throughput series
# ----------------------------------------------------------------------------

@dataclass
class Series:
    tod: np.ndarray            # wall clock, seconds of day UTC (unwrapped)
    mbps: np.ndarray           # MB/s (MiB/s as printed by the clients)
    elapsed: Optional[np.ndarray] = None   # client's own elapsed-time column
    source: str = ""
    meta: dict = field(default_factory=dict)

    def __len__(self):
        return len(self.mbps)

    @property
    def t0(self) -> float:
        return float(self.tod[0])

    def rel_to(self, t0: float) -> np.ndarray:
        return np.array([rel(t, t0) for t in self.tod])


_CONS_RE = re.compile(
    r"(?P<ts>\d{1,2}:\d{2}:\d{2}\.\d{3})\s+\[(?P<el>[\d.]+)s\]\s+Read\s+[\d,]+\s+msgs\s+"
    r"\([\d.]+\s+MB total\),\s+(?P<msgs>[\d.]+)\s+msgs/s,\s+(?P<mb>[\d.]+)\s+MB/s")


def parse_producer_timeseries(path: str) -> Series:
    df = pd.read_csv(path)
    df = df.dropna(subset=["wallClockMillis"])
    tods = unwrap(epoch_ms_to_tod(v) for v in df["wallClockMillis"].values)
    return Series(tods, df["mbPerSec"].astype(float).values,
                  df["elapsedSec"].astype(float).values, source=path,
                  meta={"epoch_ms0": float(df["wallClockMillis"].iloc[0])})


def load_producer(directory: str) -> Series:
    """Per-second append throughput from sky_producer_*_timeseries.csv."""
    ts = pick_file(directory, ["sky_producer_*_timeseries.csv"], "producer timeseries")
    s = parse_producer_timeseries(ts)
    if len(s) < 3:
        raise ValueError(f"too few samples in {ts}")
    return s


def parse_consumer_log(path: str) -> Series:
    tods, mbps, el = [], [], []
    with open(path, errors="replace") as f:
        for line in f:
            m = _CONS_RE.search(line)
            if m:
                tods.append(tod_seconds(m.group("ts")))
                mbps.append(float(m.group("mb")))
                el.append(float(m.group("el")))
    if not tods:
        raise ValueError(f"no read-throughput lines in {path}")
    return Series(unwrap(tods), np.asarray(mbps), np.asarray(el), source=path)


def consumer_files(directory: str) -> dict[tuple[str, int], str]:
    """{(cloud, run_id): path} for <cloud>_sky_consumer_<id>.log."""
    out = {}
    for p in glob.glob(os.path.join(directory, "cloud*_sky_consumer_*.log")):
        m = re.match(r"(cloud\d+)_sky_consumer_(\d+)\.log$", os.path.basename(p))
        if m:
            out[(m.group(1), int(m.group(2)))] = p
    return out


def mirror_cloud(directory: str, home: str = "cloud1",
                 run_id: Optional[int] = None) -> tuple[str, int]:
    """Auto-detect the mirror cloud (any cloudN != home) and the consumer run id.

    If several ids exist, the largest one that exists for both the home and a
    mirror cloud is used (consumer A in Fig 13(a) has id 1).
    """
    files = consumer_files(directory)
    mirrors = sorted({(c, i) for (c, i) in files if c != home
                      and (run_id is None or i == run_id)}, key=lambda x: -x[1])
    for c, i in mirrors:
        if (home, i) in files:
            return c, i
    if mirrors:
        return mirrors[0]
    raise FileNotFoundError(f"no mirror-cloud consumer output in {directory}")


# ----------------------------------------------------------------------------
# Events
# ----------------------------------------------------------------------------

def load_events(directory: str) -> dict[str, float]:
    """events.csv -> {event_name_lower: tod_seconds (UTC)} (first occurrence)."""
    path = os.path.join(directory, "events.csv")
    out: dict[str, float] = {}
    if not os.path.exists(path):
        return out
    with open(path) as f:
        for row in csv.reader(f):
            if len(row) < 2 or row[0].strip().lower() in ("event", ""):
                continue
            try:
                ms = float(row[1])
            except ValueError:
                continue
            out.setdefault(row[0].strip().lower(), epoch_ms_to_tod(ms))
    return out


def find_event(events: dict[str, float], names: Sequence[str]) -> Optional[tuple[str, float]]:
    for n in names:
        if n.lower() in events:
            return n.lower(), events[n.lower()]
    for n in names:  # substring fallback (e.g. "seal_request")
        for k, v in events.items():
            if n.lower() in k:
                return k, v
    return None


def log_event(path: str, keyword: str) -> Optional[float]:
    """Time of day of the first log line containing keyword."""
    if not path or not os.path.exists(path):
        return None
    with open(path, errors="replace") as f:
        for line in f:
            if keyword in line:
                t = tod_seconds(line[:40])
                if t is not None:
                    return t
    return None


# ----------------------------------------------------------------------------
# Measurements
# ----------------------------------------------------------------------------

@dataclass
class Downtime:
    start: float          # relative seconds (same frame as t passed in)
    end: float
    pre_mean: float
    lost_equiv_s: float   # throughput lost / pre-event mean  (seconds of full throughput)

    @property
    def duration(self) -> float:
        return max(0.0, self.end - self.start)


def measure_downtime(t: np.ndarray, v: np.ndarray, event_t: float,
                     frac: float = DOWN_FRACTION, pre_window: float = 10.0,
                     search: float = 15.0) -> Optional[Downtime]:
    """Measured downtime around event_t.

    A sample at time t covers (t - dt, t].  The downtime is the run of
    consecutive samples with throughput < frac * (mean over the pre_window
    seconds before the event), starting within `search` seconds after the
    event.  Returns start = t[first_bad] - dt, end = t[last_bad]; duration 0
    when no sample is below the threshold.
    """
    t = np.asarray(t, float)
    v = np.asarray(v, float)
    if len(t) < 3:
        return None
    dt = float(np.median(np.diff(t)))
    pre = v[(t < event_t) & (t >= event_t - pre_window)]
    if len(pre) == 0:
        pre = v[t < event_t]
    if len(pre) == 0:
        return None
    pre_mean = float(np.mean(pre))
    thr = frac * pre_mean
    idx = np.where((t > event_t - 0.5 * dt) & (t <= event_t + search) & (v < thr))[0]
    # lost throughput, integrated from the event until throughput is back to >= 90 %
    after = np.where(t > event_t)[0]
    lost = 0.0
    seen_low = False
    for i in after:
        if v[i] >= 0.9 * pre_mean and (seen_low or t[i] > event_t + search):
            break
        if v[i] < 0.9 * pre_mean:
            seen_low = True
        lost += max(0.0, pre_mean - v[i]) * dt
    lost_equiv = lost / pre_mean if pre_mean > 0 else float("nan")
    if len(idx) == 0:
        return Downtime(event_t, event_t, pre_mean, lost_equiv)
    first = idx[0]
    last = first
    while last + 1 < len(v) and v[last + 1] < thr:
        last += 1
    return Downtime(float(t[first] - dt), float(t[last]), pre_mean, lost_equiv)


def mean_between(t: np.ndarray, v: np.ndarray, a: float, b: float) -> float:
    sel = (np.asarray(t) >= a) & (np.asarray(t) <= b)
    return float(np.mean(np.asarray(v)[sel])) if sel.any() else float("nan")


def fmt(x: Optional[float], unit: str = "", nd: int = 2) -> str:
    if x is None or (isinstance(x, float) and np.isnan(x)):
        return "n/a"
    return f"{x:.{nd}f}{unit}"
