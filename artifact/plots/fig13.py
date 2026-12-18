#!/usr/bin/env python3
"""Figure 13: handling component failures.

(a) Controller failure during dup -- read throughput of the migrating consumer.
    <run-dir>/nofail/ and <run-dir>/fail/ (artifact/experiments/fig13a), each with
      cloud1_sky_consumer_<id>.log  (consumer B at the home cloud before migrating)
      <mirror>_sky_consumer_<id>.log  (consumer B' at the mirror after migrating)
      events.csv (dup, controller_fail) and the admin logs admin_server.log /
      post_failure.log ("Installed duped cloud configuration").
    The mirror cloud and consumer id are auto-detected.
    The pre-migration curve is the no-failure run's home consumer, and both
    mirror curves start where it ends (--align concat, as in the paper figure).
    --align wallclock instead places each mirror curve at its real start time.
(b) Order-replicator failure -- appender, home reader and mirror reader throughput.
    <run-dir-b>/replicator_fail/ (artifact/experiments/fig13b): sky_producer_*,
    cloud1_sky_consumer_<id>.log, <mirror>_sky_consumer_<id>.log, events.csv
    (replicator_kill, replicator_restart).
"""
import os

import numpy as np

import common as C

XLIM = (0, 60)
YLIM = (0, 5)
CATCHUP_FACTOR = 1.5   # mirror sample > 1.5x pre-migration mean == catch-up burst (local reads)
STALL_FACTOR = 0.5     # Fig 13b: mirror sample < 50% of its median == stalled
TITLE = "component failures: (a) controller, (b) order replicator"
CLAIM = ("(a) w/o failure dup completes and the migrated consumer soon reads locally "
         "(catch-up ~5 s); with failure it reads remotely (low throughput) until the restarted "
         "controller finishes the pending dup (~20 s). (b) producers/home readers unaffected; "
         "mirror readers slow (~15 s) until a new order replicator runs.")
RUN_NAME = {"nofail": "(a) without failure", "fail": "(a) with failure"}
PAPER_CATCHUP = {"nofail": "~5", "fail": "~20"}


# ----------------------------------------------------------------------------- (a)

def consumer_series(d, cloud, rid):
    """Series from <cloud>_sky_consumer_<rid>.log, or None."""
    log = os.path.join(d, f"{cloud}_sky_consumer_{rid}.log")
    if os.path.exists(log):
        try:
            return C.parse_consumer_log(log)
        except ValueError:
            pass
    return None


def start_tod(s):
    """Wall-clock time of the consumer's first read (elapsed = 0)."""
    if s is None:
        return None
    return float(s.tod[0] - s.elapsed[0])


def admin_logs(d):
    return [os.path.join(d, n) for n in ("pre_failure.log", "admin_server.log", "post_failure.log")
            if os.path.exists(os.path.join(d, n))]


def find_time(d, ev_names, keyword, after=None):
    e = C.find_event(C.load_events(d), ev_names)
    if e:
        return e[1], f"events.csv:{e[0]}"
    for p in admin_logs(d):
        t = C.log_event(p, keyword)
        if t is not None and (after is None or C.rel(t, after) >= 0):
            return t, f"{os.path.basename(p)}:'{keyword}'"
    return None, "not found"


def load_13a_run(d, summ, tag):
    if not os.path.isdir(d):
        summ.add(f"  {tag}: MISSING {d}")
        return None
    try:
        mirror, rid = C.mirror_cloud(d)
    except FileNotFoundError as e:
        summ.add(f"  {tag}: {e}")
        return None
    pre = consumer_series(d, "cloud1", rid)
    mir = consumer_series(d, mirror, rid)
    dup, dsrc = find_time(d, ["dup"], "Duplicating stream")
    fail, fsrc = find_time(d, ["controller_fail"], "Simulating controller failure")
    inst, isrc = find_time(d, ["config_installed"], "Installed duped cloud configuration",
                           after=dup)
    r = dict(dir=d, mirror=mirror, rid=rid, pre=pre, mir=mir, dup=dup, fail=fail, inst=inst,
             t0=start_tod(pre), mt0=start_tod(mir))
    summ.add(f"  {tag}: mirror={mirror} consumer id={rid}  dup from {dsrc}"
             + (f", failure from {fsrc}" if fail is not None else ""))
    if pre is not None and mir is not None and len(pre) > 2:
        pre_mean = float(np.mean(pre.mbps[1:]))
        r["pre_mean"] = pre_mean
        hi = np.where(mir.mbps > CATCHUP_FACTOR * pre_mean)[0]
        catch_el = float(mir.elapsed[hi[0]]) if len(hi) else None
        r["catch_el"] = catch_el
        remote = mir.mbps[1:hi[0]] if len(hi) and hi[0] > 1 else mir.mbps[1:2]
        local = mir.mbps[hi[0] + 1:] if len(hi) else []
        remote_med = float(np.median(remote)) if len(remote) else None
        local_med = float(np.median(local)) if len(local) else None
        summ.add(f"    pre-migration home read={pre_mean:.2f} MB/s; mirror remote read (median)="
                 f"{C.fmt(remote_med, ' MB/s')}; after catch-up={C.fmt(local_med, ' MB/s')}")
        n = RUN_NAME[tag]
        summ.metric(f"{n}: read throughput before migration", pre_mean, unit="MB/s")
        summ.metric(f"{n}: migrated reader (remote reads)", remote_med, unit="MB/s")
        summ.metric(f"{n}: migrated reader (local reads)", local_med, unit="MB/s")
        summ.add(f"    mirror reader catch-up (local reads) {C.fmt(catch_el, ' s', 1)} after it "
                 f"started reading")
        if dup is not None and catch_el is not None and r["mt0"] is not None:
            summ.add(f"    catch-up {C.rel(r['mt0'] + catch_el, dup):.1f} s after the dup call")
            summ.metric(f"{RUN_NAME[tag]}: dup -> local reads (catch-up)",
                        C.rel(r["mt0"] + catch_el, dup), PAPER_CATCHUP[tag], "s", 1)
    if dup is not None and fail is not None:
        summ.add(f"    controller failure {C.rel(fail, dup):.2f} s after the dup call")
        summ.metric(f"{RUN_NAME[tag]}: controller failure after dup", C.rel(fail, dup),
                    unit="s")
    if dup is not None and inst is not None:
        summ.add(f"    dup -> config installed: {C.rel(inst, dup):.2f} s ({isrc})")
        summ.metric(f"{RUN_NAME[tag]}: dup -> configuration installed", C.rel(inst, dup),
                    unit="s")
    return r


def draw_13a(ax, d, args, summ):
    nf = load_13a_run(os.path.join(d, "nofail"), summ, "nofail")
    fl = load_13a_run(os.path.join(d, "fail"), summ, "fail")
    base = nf if (nf and nf["pre"] is not None) else fl
    if not base or base["pre"] is None:
        C.missing_panel(ax, "no Fig 13(a) data")
        return
    pre = base["pre"]
    pre_end = float(pre.elapsed.max())
    ax.plot(pre.elapsed, pre.mbps, label="pre-migration", linewidth=1, color="purple", zorder=3)
    for run, label, color, ls in ((nf, "without failure", "green", "-."),
                                  (fl, "with failure", "orange", "--")):
        if not run or run["mir"] is None:
            continue
        if args.align == "wallclock" and run["mt0"] is not None and run["t0"] is not None:
            off = C.rel(run["mt0"], run["t0"])
        else:
            off = pre_end
        ax.plot(run["mir"].elapsed + off, run["mir"].mbps, label=label, linewidth=1,
                color=color, linestyle=ls, zorder=3)
    dup_rel = None
    if base["dup"] is not None and base["t0"] is not None:
        dup_rel = C.rel(base["dup"], base["t0"])
        ax.axvline(dup_rel, linestyle="--", linewidth=1, alpha=0.7, color="tab:grey")
        ax.text(dup_rel - 1.0, YLIM[1] * 0.45, "dup\ninitiated", rotation=90, va="bottom",
                ha="right", fontsize=7, weight="bold")
        summ.add(f"  plot: dup line at t={dup_rel:.2f} s")
    if fl and fl["fail"] is not None and fl["dup"] is not None and dup_rel is not None:
        if args.align == "wallclock" and fl["t0"] is not None:
            f_rel = C.rel(fl["fail"], fl["t0"])
        else:
            f_rel = dup_rel + C.rel(fl["fail"], fl["dup"])
        ax.axvline(f_rel, color="tab:grey", linestyle=":", linewidth=1, alpha=0.7)
        ax.text(f_rel + 1, YLIM[1] * 0.02, "controller failed", va="bottom", ha="left",
                fontsize=7, weight="bold")
        summ.add(f"  plot: controller-failed line at t={f_rel:.2f} s")
    ax.set_xlim(*XLIM)
    ax.set_ylim(*YLIM)
    ax.set_xlabel("time (s)", labelpad=0)
    ax.set_ylabel("Throughput (MB/s)", labelpad=0)


# ----------------------------------------------------------------------------- (b)

def draw_13b(ax, d, summ):
    rd = os.path.join(d, "replicator_fail")
    if not os.path.isdir(rd):
        summ.add(f"  MISSING {rd}")
        C.missing_panel(ax, "no Fig 13(b) data")
        return
    try:
        prod = C.load_producer(rd)
        mirror, rid = C.mirror_cloud(rd)
        home = C.parse_consumer_log(os.path.join(rd, f"cloud1_sky_consumer_{rid}.log"))
        mir = C.parse_consumer_log(os.path.join(rd, f"{mirror}_sky_consumer_{rid}.log"))
    except (FileNotFoundError, ValueError) as e:
        summ.add(f"  {e}")
        C.missing_panel(ax, "incomplete Fig 13(b) data")
        return
    t0 = min(prod.t0, home.t0, mir.t0)
    tp, th, tm = prod.rel_to(t0), home.rel_to(t0), mir.rel_to(t0)
    sl = slice(1, -2)
    ax.plot(tp[sl], prod.mbps[sl], label="appender", linewidth=2, color="tab:cyan", zorder=3)
    ax.plot(th[sl], home.mbps[sl], label="home reader", color="red", linewidth=1, zorder=3)
    ax.plot(tm[sl], mir.mbps[sl], label="mirror reader", color="blue", linewidth=1,
            linestyle="-.", zorder=3)
    summ.add(f"  producer={os.path.basename(prod.source)}  mirror={mirror} consumer id={rid}")

    ev = C.load_events(rd)
    e = C.find_event(ev, ["replicator_kill", "replicator_fail", "kill_replicator"])
    steady = float(np.median(mir.mbps[tm > 5])) if np.any(tm > 5) else float(np.median(mir.mbps))
    f_rel, fsrc = (C.rel(e[1], t0), f"events.csv:{e[0]}") if e else (None, None)
    if f_rel is None:
        summ.add("  replicator failure time: not found in events.csv")
    else:
        ax.axvline(f_rel, linestyle="--", linewidth=1, alpha=0.7, color="tab:grey", zorder=4)
        ax.text(f_rel - 1, YLIM[1] * 0.05, "replicator\nfailed", rotation=90, va="bottom",
                ha="right", fontsize=7, weight="bold")
        summ.add(f"  replicator failure at t={f_rel:.1f} s ({fsrc})")
        rs = C.find_event(ev, ["replicator_restart", "restart_replicator"])
        if rs:
            summ.add(f"  replicator restarted at t={C.rel(rs[1], t0):.1f} s "
                     f"({C.rel(rs[1], t0) - f_rel:.1f} s after the failure)")
            summ.metric("(b) replicator down (failure -> restart)", C.rel(rs[1], t0) - f_rel,
                        unit="s", nd=1)
        after = np.where((tm > f_rel + 1) & (mir.mbps < STALL_FACTOR * steady))[0]
        if len(after):
            rec = np.where((tm > tm[after[0]]) & (mir.mbps >= 0.8 * steady))[0]
            if len(rec):
                summ.add(f"  mirror reader slow period: {tm[rec[0]] - f_rel:.1f} s "
                         f"(back to local reads at t={tm[rec[0]]:.1f} s; steady {steady:.2f} MB/s, "
                         f"stalled mean {np.mean(mir.mbps[after[0]:rec[0]]):.2f} MB/s)")
                summ.metric("(b) mirror reader slow period", tm[rec[0]] - f_rel, "~15", "s", 1)
                summ.metric("(b) mirror reader (stalled)", float(np.mean(mir.mbps[after[0]:rec[0]])),
                            unit="MB/s")
                summ.metric("(b) mirror reader (steady)", steady, unit="MB/s")
        for name, t, v in (("appender", tp, prod.mbps), ("home reader", th, home.mbps)):
            b = C.mean_between(t, v, f_rel - 15, f_rel)
            a = C.mean_between(t, v, f_rel + 1, f_rel + 16)
            summ.add(f"  {name:11s} mean 15 s before / after failure: {b:.2f} / {a:.2f} MB/s")
            summ.metric(f"(b) {name} (15 s before failure)", b, unit="MB/s")
            summ.metric(f"(b) {name} (15 s after failure)", a, unit="MB/s")
    ax.set_xlim(*XLIM)
    ax.set_ylim(*YLIM)
    ax.set_xlabel("time (s)", labelpad=0)
    ax.set_ylabel("Throughput (MB/s)", labelpad=0)


def main():
    ap = C.base_parser("fig13", __doc__, "fig13a")
    ap.add_argument("--run-dir-b", default=None,
                    help="reproduced Fig 13(b) dir (default: <run-dir>/../fig13b)")
    ap.add_argument("--align", choices=["concat", "wallclock"], default="concat",
                    help="Fig 13(a) mirror-curve placement (default: %(default)s)")
    args = ap.parse_args()
    da = os.path.abspath(args.run_dir)
    db = os.path.abspath(args.run_dir_b or os.path.join(os.path.dirname(da), "fig13b"))
    have_a = C.require_run_dir(da, "fig13(a)", "artifact/experiments/fig13a/run.sh")
    have_b = C.require_run_dir(db, "fig13(b)", "artifact/experiments/fig13b/run.sh")
    if not (have_a or have_b):
        return
    C.setup_style()
    summ = C.Summary("fig13", TITLE, CLAIM)
    fig, axes = C.make_grid(1, 2, panel_w=3.0, panel_h=2.3)
    summ.section(f"Reproduced (a): {da}")
    if have_a:
        draw_13a(axes[0][0], da, args, summ)
    else:
        summ.add("  skipped (no results)")
        C.missing_panel(axes[0][0], "no Fig 13(a) results\n(run fig13a)")
    summ.section(f"Reproduced (b): {db}")
    if have_b:
        draw_13b(axes[0][1], db, summ)
    else:
        summ.add("  skipped (no results)")
        C.missing_panel(axes[0][1], "no Fig 13(b) results\n(run fig13b)")
    axes[0][1].set_ylabel("")
    C.row_title(axes[0][0], "(a) Controller failure")
    C.row_title(axes[0][1], "(b) Order replicator failure")
    for a in axes[0]:
        if a.get_legend_handles_labels()[0]:
            a.legend(loc="upper center", bbox_to_anchor=(0.5, -0.3), ncol=3,
                     frameon=False, fontsize=7, handlelength=1.5, columnspacing=0.6)
    fig.tight_layout()
    summ.write(args.out, C.save(fig, args.out, "fig13"), output=args.output)


if __name__ == "__main__":
    main()
