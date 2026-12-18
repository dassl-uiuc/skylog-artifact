#!/usr/bin/env python3
"""Figure 7 (Kafka panel only): static e2e latency CDF, CIEL vs MM, home & mirror.

Reads <dir>/order/e2elatency_distribution_cloud{1,2}.csv (CIEL = SkyLog order
mode) and <dir>/data/e2elatency_distribution_cloud{1,2}.csv (MM = data
replicator baseline).  cloud1 = home, cloud2 = mirror (before the move).
Figure 8 has its own run (with the move).  The Inkless panel (b) is not part of
the artifact (needs AWS/Azure object stores).
With --run-dir, the reproduced CDF is drawn above the paper's CDF (from the
percentile tables in artifact/expected/fig07_08) and both sets of numbers are
printed.
"""
import os

import common as C

XLIM = (0, 100)
TITLE = "static e2e latency CDF (Kafka): CIEL vs MM, home & mirror"
CLAIM = ("home latency identical; mirror median 1.37x lower with CIEL "
         "(CIEL mirror p50 ~30 ms vs MM ~41 ms).")

SERIES = [
    # sub-dir, cloud, label, colour, marker, is_mirror, markevery, linestyle
    ("order", "cloud1", "CIEL home", C.C_CIEL_HOME, "^", False, (0, 33), "-"),
    ("data", "cloud1", "MM home", C.C_MM_HOME, "D", False, (17, 33), "--"),
    ("order", "cloud2", "CIEL mirror", C.C_CIEL_MIRROR, "o", True, 18, "-"),
    ("data", "cloud2", "MM mirror", C.C_MM_MIRROR, "s", True, 18, "-"),
]


def draw_cdf_panel(ax, series_rows, base, summary, arrow_pair, dfs=None):
    """series_rows: list of (path, label, colour, marker, is_mirror, markevery, ls).
    If dfs is a dict, it is filled with {label: percentile table} of the drawn curves."""
    p50 = {}
    loaded = []
    for path, label, color, marker, is_mirror, markevery, ls in series_rows:
        if not os.path.exists(path):
            summary.add(f"  {label:12s} MISSING {path}")
            continue
        df = C.load_percentiles(path)
        loaded.append((df, label, color, marker, is_mirror, markevery, ls))
        if dfs is not None:
            dfs[label] = df
        p50[label] = C.latency_at(df, 50)
        summary.add(f"  {label:12s} p50={C.fmt(p50[label], ' ms')}  "
                    f"p99={C.fmt(C.latency_at(df, 99), ' ms')}  "
                    f"mean={C.fmt(C.mean_from_percentiles(df), ' ms')}")
    for df, label, color, marker, is_mirror, markevery, ls in loaded:
        if is_mirror:
            ax.vlines(p50[label], 0, 0.5, colors=color, linestyles=":", linewidth=1.0,
                      zorder=1, clip_on=False)
    for df, label, color, marker, is_mirror, markevery, ls in loaded:
        if markevery is None:
            markevery = max(1, len(df) // 10)
        ax.plot(df["LatencyMs"].values, df["Percentile"].values / 100.0, label=label,
                color=color, linewidth=1.2, linestyle=ls, marker=marker,
                markevery=markevery, markersize=2.5, zorder=3)
    ax.set_ylim(0, 1)
    ax.set_ylabel("CDF")
    ax.set_xlabel("E2E Latency (ms)", labelpad=1)
    fast, slow = arrow_pair
    if fast in p50 and slow in p50 and p50[fast] > 0:
        ratio = p50[slow] / p50[fast]
        ax.annotate("", xy=(p50[fast], 0.5), xytext=(p50[slow], 0.5),
                    arrowprops=dict(arrowstyle="->", color="#14532d", lw=0.9,
                                    shrinkA=0, shrinkB=0), zorder=4)
        ax.text(0.5 * (p50[fast] + p50[slow]) + 2, 0.56, f"{ratio:.2f}\u00d7",
                ha="center", va="bottom", fontsize=7, fontweight="bold",
                color="#14532d", zorder=5)
        summary.add(f"  median ratio {slow} / {fast} = {ratio:.2f}x")
    return p50


def record_cdfs(summary, dfs, paper, prefix="", ratio=None):
    """Final numbers of one CDF panel: p50/p99/mean per curve (+ median ratio
    slow/fast for ratio=(fast, slow)), and the percentile tables."""
    kw = "paper" if paper else "reproduced"
    for label, df in dfs.items():
        name = f"{prefix}{label}"
        summary.cdf(name, df, paper)
        summary.metric(f"{name} p50", unit="ms", nd=1, **{kw: C.latency_at(df, 50)})
        summary.metric(f"{name} p99", unit="ms", nd=1, **{kw: C.latency_at(df, 99)})
        summary.metric(f"{name} mean", unit="ms", nd=1, **{kw: C.mean_from_percentiles(df)})
    if ratio:
        fast, slow = ratio
        if fast in dfs and slow in dfs:
            r = C.latency_at(dfs[slow], 50) / C.latency_at(dfs[fast], 50)
            summary.metric(f"{prefix}median ratio {slow} / {fast}", unit="x", **{kw: r})


def main():
    ap = C.base_parser("fig07", __doc__, "fig07", "fig07_08")
    args = ap.parse_args()
    C.setup_style()
    rows = C.rows_for(args)
    s = C.Summary("fig07", TITLE, CLAIM)
    fig, axes = C.make_grid(len(rows), 1, panel_w=3.6, panel_h=1.7)
    for r, (label, d) in enumerate(rows):
        ax = axes[r][0]
        s.section(f"{label}: {d}")
        series = [(C.e2e_csv(os.path.join(d, sub), cloud), lab, col, mk, mir, me, ls)
                  for sub, cloud, lab, col, mk, mir, me, ls in SERIES]
        if not any(os.path.exists(x[0]) for x in series):
            C.missing_panel(ax, "no data")
        else:
            dfs = {}
            draw_cdf_panel(ax, series, d, s, ("CIEL mirror", "MM mirror"), dfs)
            record_cdfs(s, dfs, label == C.PAPER, ratio=("CIEL mirror", "MM mirror"))
        ax.set_xlim(*XLIM)
        C.row_title(ax, label)
        if r < len(rows) - 1:
            ax.set_xlabel("")
    h, l = axes[0][0].get_legend_handles_labels()
    if not h:
        h, l = axes[-1][0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", bbox_to_anchor=(0.5, 1.0 + 0.06 / len(rows)),
               ncol=4, frameon=False, columnspacing=0.8, handlelength=1.5)
    fig.tight_layout(rect=(0, 0, 1, 0.93 if len(rows) == 1 else 0.96))
    s.write(args.out, C.save(fig, args.out, "fig07"),
            output=args.output if args.run_dir else None)


if __name__ == "__main__":
    main()
