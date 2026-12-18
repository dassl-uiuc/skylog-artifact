#!/usr/bin/env python3
"""Figure 9: reconfiguration (move) with a client failure -- CIEL (fuzzy) vs pure
client-lease-based (seal) append throughput.

Reads <run-dir>/fuzzy/ and <run-dir>/seal/ (artifact/experiments/fig09):
sky_producer_*_timeseries.csv and events.csv (seal / collapse epoch_ms).
Each series is plotted relative to its own first throughput sample.  The
shaded downtime band is *measured*: consecutive samples below 10% of the
pre-move mean.
"""
import os

import common as C

XLIM = (10, 60)
YLIM = (0, 5)
MOVE_EVENTS = ["seal", "collapse", "move_start", "move"]
TITLE = "move with a failed producer: CIEL fuzzy vs pure client-lease (seal)"
CLAIM = ("the pure client-lease approach waits for the failed client's 10 s session to "
         "expire (~13 s downtime); CIEL has no downtime.")
PAPER_DOWNTIME = {"fuzzy": "0", "seal": "~13"}
METRIC_NAME = {"fuzzy": "CIEL", "seal": "Pure client-lease"}


def move_time(d: str):
    """Move-initiated time of day from events.csv."""
    ev = C.find_event(C.load_events(d), MOVE_EVENTS)
    if ev:
        return ev[1], f"events.csv:{ev[0]}"
    return None, "not found in events.csv"


def load_run(d: str):
    s = C.load_producer(d)
    t = s.rel_to(s.t0)
    mt, src = move_time(d)
    m_rel = C.rel(mt, s.t0) if mt is not None else None
    dt = C.measure_downtime(t, s.mbps, m_rel) if m_rel is not None else None
    return s, t, m_rel, src, dt


def draw(ax, d, summ):
    fz, sl = os.path.join(d, "fuzzy"), os.path.join(d, "seal")
    have = [os.path.isdir(x) for x in (fz, sl)]
    if not any(have):
        C.missing_panel(ax, "no fuzzy or seal run")
        return
    res = {}
    for name, sub, label, color, ls in (("fuzzy", fz, "CIEL", "tab:blue", "-"),
                                        ("seal", sl, "Pure client-\nlease-based",
                                         "tab:orange", "-.")):
        if not os.path.isdir(sub):
            summ.add(f"  {name}: MISSING {sub}")
            continue
        try:
            s, t, m_rel, src, dt = load_run(sub)
        except (FileNotFoundError, ValueError) as e:
            summ.add(f"  {name}: {e}")
            continue
        res[name] = (t, s, m_rel, dt)
        ax.plot(t[1:], s.mbps[1:], label=label, color=color, linestyle=ls, zorder=3)
        summ.add(f"  {name:5s}: producer={os.path.basename(s.source)}  move at "
                 f"t={C.fmt(m_rel, ' s', 1)} ({src})")
        if dt:
            summ.add(f"         pre-move mean={dt.pre_mean:.2f} MB/s  measured downtime "
                     f"(<{int(C.DOWN_FRACTION*100)}% of pre-move mean)={dt.duration:.1f} s"
                     f"  [{dt.start:.1f}, {dt.end:.1f}]  lost-throughput-equivalent="
                     f"{dt.lost_equiv_s:.1f} s")
            post = C.mean_between(t, s.mbps, dt.end + 5, dt.end + 20)
            summ.add(f"         post-move mean (5-20 s after recovery)={C.fmt(post, ' MB/s')}")
            n = METRIC_NAME[name]
            summ.metric(f"{n}: downtime after move", dt.duration, PAPER_DOWNTIME[name], "s", 1)
            summ.metric(f"{n}: throughput before move", dt.pre_mean, unit="MB/s")
            summ.metric(f"{n}: throughput after move", post, unit="MB/s")
    ax.set_xlim(*XLIM)
    ax.set_ylim(*YLIM)
    ax.set_xlabel("time (s)", labelpad=0)
    ax.set_ylabel("Throughput (MB/s)", labelpad=0)
    top = YLIM[1]
    if "seal" in res and res["seal"][2] is not None:
        _, _, m, dt = res["seal"]
        ax.axvline(m, linestyle="--", linewidth=1, alpha=0.7, color="tab:grey", zorder=4)
        ax.text(m - 1, top * 0.65, "move\ninitiated", rotation=90, va="top", ha="right",
                fontsize=7, weight="bold")
        if dt and dt.duration > 0:
            ax.axvspan(dt.start, dt.end, alpha=0.15, color="red", linewidth=0)
            ax.text(dt.end + 1, top * 0.3,
                    f"downtime in\npure client-\nlease-based\n({dt.duration:.0f} s, measured)",
                    va="center", ha="left", fontsize=6.5, color=(1, 0, 0, 0.6), weight="bold")
    if "fuzzy" in res and res["fuzzy"][2] is not None:
        m = res["fuzzy"][2]
        dtf = res["fuzzy"][3]
        txt = "no downtime\nin CIEL" if (dtf is None or dtf.duration == 0) else \
            f"CIEL downtime\n{dtf.duration:.0f} s"
        ax.annotate(txt, xy=(m + 2, top * 0.75), xytext=(m + 10, top * 0.88),
                    fontsize=7, color="tab:blue", weight="bold",
                    arrowprops=dict(arrowstyle="->", color="tab:blue", lw=1.2, relpos=(0, 0.5)),
                    va="center", ha="left")


def main():
    ap = C.base_parser("fig09", __doc__, "fig09")
    args = ap.parse_args()
    d = os.path.abspath(args.run_dir)
    if not C.require_run_dir(d, "fig09", "artifact/experiments/fig09/run.sh"):
        return
    C.setup_style()
    summ = C.Summary("fig09", TITLE, CLAIM)
    fig, axes = C.make_grid(1, 1, panel_w=3.4, panel_h=1.8)
    ax = axes[0][0]
    summ.section(f"Reproduced: {d}")
    draw(ax, d, summ)
    h, l = ax.get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", bbox_to_anchor=(0.5, 1.08), ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.9))
    summ.write(args.out, C.save(fig, args.out, "fig09"), output=args.output)


if __name__ == "__main__":
    main()
