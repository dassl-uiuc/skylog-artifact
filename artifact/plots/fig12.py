#!/usr/bin/env python3
"""Figure 12: cloud outage -- append throughput while the whole home cloud is stopped.

Reads <run-dir>/outage/ (artifact/experiments/fig12): sky_producer_*_timeseries.csv;
outage time from events.csv (outage | stop_home | kill_home); recover call
from events.csv (recover).
"""
import os

import common as C

XLIM = (0, 100)
TITLE = "cloud outage: producer throughput"
CLAIM = ("producers stall (~10 s) right after the home-cloud outage and resume once the "
         "controller installs a configuration with a new home log at the mirror. (The "
         "controller's detection is emulated by the run script calling /recover.)")


def event_time(d, names):
    e = C.find_event(C.load_events(d), names)
    if e:
        return e[1], f"events.csv:{e[0]}"
    return None, "not found in events.csv"


def draw(ax, d, summ):
    od = os.path.join(d, "outage")
    try:
        s = C.load_producer(od)
    except (FileNotFoundError, ValueError) as e:
        summ.add(f"  {e}")
        C.missing_panel(ax, "no producer output")
        return
    t = s.rel_to(s.t0)
    ax.plot(t[1:], s.mbps[1:], zorder=3, color="tab:blue")
    ax.set_xlim(*XLIM)
    ax.set_ylim(bottom=0, top=max(1.0, float(max(s.mbps[1:])) * 1.1))
    ax.set_xlabel("time (s)", labelpad=0)
    ax.set_ylabel("Throughput (MB/s)", labelpad=0)
    summ.add(f"  producer={os.path.basename(s.source)}")
    ot, osrc = event_time(od, ["outage", "stop_home", "kill_home", "stop_cloud1"])
    if ot is None:
        summ.add("  outage time: not found")
        return
    o = C.rel(ot, s.t0)
    ax.axvline(o, linestyle="--", linewidth=1, alpha=0.7, color="tab:grey", zorder=4)
    ax.text(o - 2, ax.get_ylim()[1] * 0.6, "cluster\noutage", rotation=90, va="top",
            ha="right", fontsize=7, weight="bold")
    summ.add(f"  outage at t={o:.1f} s ({osrc})")
    rt, rsrc = event_time(od, ["recover"])
    if rt is not None:
        r = C.rel(rt, s.t0)
        summ.add(f"  recover call at t={r:.1f} s ({rsrc}), {r - o:.1f} s after the outage")
        summ.metric("outage -> recover call", r - o, unit="s", nd=1)
    dt = C.measure_downtime(t, s.mbps, o)
    if dt:
        summ.add(f"  pre-outage mean={dt.pre_mean:.2f} MB/s  measured outage downtime "
                 f"(<{int(C.DOWN_FRACTION*100)}% of mean)={dt.duration:.1f} s "
                 f"[{dt.start:.1f}, {dt.end:.1f}]")
        summ.metric("producer downtime after outage", dt.duration, "~10", "s", 1)
        summ.metric("throughput before outage", dt.pre_mean, unit="MB/s")
        if dt.duration > 0:
            ax.axvspan(dt.start, dt.end, alpha=0.12, color="red", linewidth=0)
            post = C.mean_between(t, s.mbps, dt.end + 3, dt.end + 30)
            summ.add(f"  post-recovery mean (3-30 s after)={C.fmt(post, ' MB/s')} "
                     f"({post / dt.pre_mean * 100:.0f}% of pre-outage)")
            summ.metric("throughput after recovery", post, unit="MB/s")
            summ.metric("throughput after / before", post / dt.pre_mean * 100, unit="%", nd=0)


def main():
    ap = C.base_parser("fig12", __doc__, "fig12")
    args = ap.parse_args()
    d = os.path.abspath(args.run_dir)
    if not C.require_run_dir(d, "fig12", "artifact/experiments/fig12/run.sh"):
        return
    C.setup_style()
    summ = C.Summary("fig12", TITLE, CLAIM)
    fig, axes = C.make_grid(1, 1, panel_w=3.2, panel_h=1.7)
    summ.section(f"Reproduced: {d}")
    draw(axes[0][0], d, summ)
    fig.tight_layout()
    summ.write(args.out, C.save(fig, args.out, "fig12"), output=args.output)


if __name__ == "__main__":
    main()
