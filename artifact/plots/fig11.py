#!/usr/bin/env python3
"""Figure 11: reconfiguration compared with MC-Corfu seal -- append throughput.

MC-Corfu line: <run-dir>/corfu_move/ (artifact/experiments/fig11):
  sky_producer_*_timeseries.csv; reconfiguration start/phases from
  corfu_reconfig.csv (startedAtMillis, sealMs, activateMs, installMs, totalMs),
  else events.csv.
CIEL line: the fuzzy run of Figure 9 (<ciel-dir>, default <run-dir>/../fig09/fuzzy).
Each line is relative to its own first throughput sample.  The shaded band is
the *measured* MC-Corfu downtime (samples < 10% of the pre-move mean), the
lighter band the reconfiguration window from corfu_reconfig.csv (start + totalMs).
"MC-Corfu: lowest throughput during reconfiguration" is the minimum 1-s sample in
[start - 1 s, start + totalMs + 2 s], as % of the pre-move mean.
"""
import os

import pandas as pd

import common as C
from fig09 import load_run as load_ciel

XLIM = (10, 60)
YLIM = (0, 5)
TITLE = "reconfiguration: CIEL (fuzzy) vs MC-Corfu seal"
CLAIM = ("MC-Corfu blocks all operations while sealing/installing the new epoch "
         "(~2 s reconfiguration, downtime); CIEL appends continue without interruption.")


def corfu_reconfig(d: str):
    """-> (start_tod, row dict or None, source)."""
    path = os.path.join(d, "corfu_reconfig.csv")
    if os.path.exists(path):
        df = pd.read_csv(path)
        if len(df):
            if len(df) > 1:
                C.warn(f"{path}: {len(df)} rows, using the last one")
            row = df.iloc[-1].to_dict()
            return C.epoch_ms_to_tod(row["startedAtMillis"]), row, "corfu_reconfig.csv"
    ev = C.find_event(C.load_events(d), ["reconfig_start", "move_mirror", "move"])
    if ev:
        return ev[1], None, f"events.csv:{ev[0]}"
    return None, None, "not found"


def draw(ax, d, ciel_dir, summ):
    drew = False
    if ciel_dir and os.path.isdir(ciel_dir):
        try:
            s, t, m_rel, src, dt = load_ciel(ciel_dir)
            ax.plot(t[1:], s.mbps[1:], label="CIEL", color="tab:blue", zorder=3)
            drew = True
            summ.add(f"  CIEL (fig09 fuzzy {ciel_dir}): move at t={C.fmt(m_rel, ' s', 1)} ({src}); "
                     f"measured downtime={C.fmt(dt.duration if dt else None, ' s', 1)}")
            summ.metric("CIEL: downtime after move", dt.duration if dt else None, "0", "s", 1)
        except (FileNotFoundError, ValueError) as e:
            summ.add(f"  CIEL: {e}")
    else:
        summ.add(f"  CIEL: MISSING {ciel_dir} (run artifact/experiments/fig09/run.sh)")
    cd = os.path.join(d, "corfu_move")
    if not os.path.isdir(cd):
        summ.add(f"  MC-Corfu: MISSING {cd}")
    else:
        try:
            s = C.load_producer(cd)
            t = s.rel_to(s.t0)
            ax.plot(t[1:], s.mbps[1:], label="MC-Corfu\nSeal", color="tab:green",
                    linestyle="--", zorder=3)
            drew = True
            start, row, src = corfu_reconfig(cd)
            summ.add(f"  MC-Corfu: producer={os.path.basename(s.source)}")
            if start is not None:
                st = C.rel(start, s.t0)
                ax.axvline(st, linestyle=":", linewidth=1, color="tab:green", alpha=0.7, zorder=4)
                summ.add(f"  MC-Corfu reconfig start t={st:.1f} s ({src})")
                if row is not None:
                    # light band: reconfiguration window reported by the Corfu admin
                    ax.axvspan(st, st + float(row["totalMs"]) / 1000.0, alpha=0.12,
                               color="tab:green", linewidth=0)
                    summ.add("  MC-Corfu reconfig phases: seal={sealMs:.0f} ms  activate="
                             "{activateMs:.0f} ms  install={installMs:.0f} ms  total="
                             "{totalMs:.0f} ms".format(**row))
                    for k, n in (("sealMs", "seal"), ("activateMs", "activate"),
                                 ("installMs", "install")):
                        summ.metric(f"MC-Corfu reconfiguration: {n} phase", float(row[k]),
                                    unit="ms", nd=0)
                    summ.metric("MC-Corfu reconfiguration: total", float(row["totalMs"]),
                                "~2000", "ms", 0)
                dt = C.measure_downtime(t, s.mbps, st)
                if dt:
                    summ.add(f"  MC-Corfu pre-move mean={dt.pre_mean:.2f} MB/s  measured downtime "
                             f"(<{int(C.DOWN_FRACTION*100)}% of mean)={dt.duration:.1f} s "
                             f"[{dt.start:.1f}, {dt.end:.1f}]  lost-throughput-equivalent="
                             f"{dt.lost_equiv_s:.1f} s")
                    summ.metric("MC-Corfu: downtime after move", dt.duration, unit="s", nd=1)
                    summ.metric("MC-Corfu: throughput before move", dt.pre_mean, unit="MB/s")
                    # Robust to sampling: a ~2 s stall straddling two 1-s sample boundaries
                    # may leave no sample below the downtime threshold, but it still drags the
                    # minimum down. Window: [start - 1 s, start + total + 2 s].
                    total_s = float(row["totalMs"]) / 1000.0 if row is not None else 2.0
                    win = (t >= st - 1.0) & (t <= st + total_s + 2.0)
                    if win.any() and dt.pre_mean > 0:
                        low = 100.0 * float(s.mbps[win].min()) / dt.pre_mean
                        summ.add(f"  MC-Corfu lowest throughput in [{st - 1.0:.1f}, "
                                 f"{st + total_s + 2.0:.1f}] s = {low:.0f}% of pre-move mean")
                        summ.metric("MC-Corfu: lowest throughput during reconfiguration", low,
                                    "0", "%", 0)
                    a, b = (dt.start, dt.end) if dt.duration > 0 else (st, st + 1)
                    ax.axvspan(a, b, alpha=0.25, color="tab:green", linewidth=0)
                    ax.text(b + 1.5, YLIM[1] * 0.4, "downtime\nin MC-Corfu", va="center",
                            ha="left", fontsize=7, color="tab:green", alpha=0.75, weight="bold")
        except (FileNotFoundError, ValueError) as e:
            summ.add(f"  MC-Corfu: {e}")
    if not drew:
        C.missing_panel(ax, "no data")
        return
    ax.set_xlim(*XLIM)
    ax.set_ylim(*YLIM)
    ax.set_xlabel("time (s)", labelpad=0)
    ax.set_ylabel("Throughput (MB/s)", labelpad=0)


def main():
    ap = C.base_parser("fig11", __doc__, "fig11")
    ap.add_argument("--ciel-dir", default=None,
                    help="CIEL fuzzy run (default: <run-dir>/../fig09/fuzzy)")
    args = ap.parse_args()
    d = os.path.abspath(args.run_dir)
    if not C.require_run_dir(d, "fig11", "artifact/experiments/fig11/run.sh"):
        return
    ciel = os.path.abspath(args.ciel_dir or os.path.join(os.path.dirname(d), "fig09", "fuzzy"))
    C.setup_style()
    summ = C.Summary("fig11", TITLE, CLAIM)
    fig, axes = C.make_grid(1, 1, panel_w=3.4, panel_h=1.8)
    ax = axes[0][0]
    summ.section(f"Reproduced: {d}")
    draw(ax, d, ciel, summ)
    h, l = ax.get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", bbox_to_anchor=(0.5, 1.08), ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.9))
    summ.write(args.out, C.save(fig, args.out, "fig11"), output=args.output)


if __name__ == "__main__":
    main()
