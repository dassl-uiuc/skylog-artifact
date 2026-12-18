#!/usr/bin/env python3
"""Figure 10: mean mirror e2e latency, CIEL vs MC-Corfu, local disks and object store.

Local disks (reproducible on CloudLab):
  MC-Corfu  <run-dir>/corfu_local/e2elatency_distribution_cloud3.csv
  CIEL      <ciel-dir>/e2elatency_distribution_cloud2.csv
            (= the Fig 7 mirror line; default <run-dir>/../fig07/order)
Object store (needs AWS S3 + Azure Blob + RDS -> NOT reproduced; always drawn
from the paper's percentile tables, hatched in the reproduced row):
  <paper-dir>/object_store/{corfu,ciel}/e2elatency_distribution_cloud3.csv
Paper row: <paper-dir>/corfu_local and <paper-ciel-dir> (artifact/expected).
Means are integrated from the percentile tables.
"""
import os

import numpy as np

import common as C

YLIM = (1, 1500)
GROUPS = ["Local disks", "Object store"]
TITLE = "mean mirror e2e latency, CIEL vs MC-Corfu"
CLAIM = ("local disks -> little benefit (similar means); object store -> CIEL 1.42x lower "
         "average e2e latency (object-store group needs AWS/Azure, not reproduced here).")
# bar key -> curve / metric label
LABELS = {
    "local_corfu": "MC-Corfu mirror (local disks)",
    "local_ciel": "CIEL mirror (local disks)",
    "obj_corfu": "MC-Corfu mirror (object store)",
    "obj_ciel": "CIEL mirror (object store)",
}


def bars_for(local_corfu, local_ciel, obj_corfu, obj_ciel, summ, paper=False):
    """Mean of each bar; also records the final numbers (object-store bars only
    as paper values, since they are never reproduced)."""
    vals = {}
    for key, path in (("local_corfu", local_corfu), ("local_ciel", local_ciel),
                      ("obj_corfu", obj_corfu), ("obj_ciel", obj_ciel)):
        if path and os.path.exists(path):
            df = C.load_percentiles(path)
            vals[key] = C.mean_from_percentiles(df)
            if paper or key.startswith("local"):
                summ.cdf(LABELS[key], df, paper)
            extra = "" if df["Percentile"].max() >= 99 else \
                f"  (table stops at p{int(df['Percentile'].max())})"
            summ.add(f"  {key:12s} mean={vals[key]:8.2f} ms  p50={C.latency_at(df, 50):8.2f} ms"
                     f"  <- {path}{extra}")
        else:
            vals[key] = np.nan
            summ.add(f"  {key:12s} MISSING {path}")
    for g, a, b in (("Local disks", "local_corfu", "local_ciel"),
                    ("Object store", "obj_corfu", "obj_ciel")):
        if not (np.isnan(vals[a]) or np.isnan(vals[b])) and vals[b] > 0:
            summ.add(f"  {g:13s} MC-Corfu/CIEL = {vals[a] / vals[b]:.2f}x")
    kw = "paper" if paper else "reproduced"
    for g, a, b in (("local disks", "local_corfu", "local_ciel"),
                    ("object store", "obj_corfu", "obj_ciel")):
        ratio = vals[a] / vals[b] if vals[b] > 0 else np.nan
        if paper or g == "local disks":
            summ.metric(f"{LABELS[a]}: mean", unit="ms", nd=1, **{kw: vals[a]})
            summ.metric(f"{LABELS[b]}: mean", unit="ms", nd=1, **{kw: vals[b]})
            summ.metric(f"{g}: mean ratio MC-Corfu / CIEL", unit="x", **{kw: ratio})
        else:
            for name in (f"{LABELS[a]}: mean", f"{LABELS[b]}: mean",
                         f"{g}: mean ratio MC-Corfu / CIEL"):
                summ.metric(name, reproduced="not reproduced")
    return vals


def draw(ax, vals, reproduced: bool):
    x = np.arange(len(GROUPS))
    w = 0.34
    corfu = [vals["local_corfu"], vals["obj_corfu"]]
    ciel = [vals["local_ciel"], vals["obj_ciel"]]
    for label, vs, color, pos in (("MC-Corfu mirror", corfu, C.C_CORFU, x - w / 2),
                                  ("CIEL mirror", ciel, C.C_CIEL_MIRROR, x + w / 2)):
        for gi, (xi, v) in enumerate(zip(pos, vs)):
            if np.isnan(v):
                ax.text(xi, YLIM[0] * 2, "n/a", ha="center", va="bottom", fontsize=6)
                continue
            hatched = reproduced and gi == 1
            ax.bar(xi, v, w, label=label if gi == 0 else None, color=color,
                   edgecolor="0.35" if hatched else "white",
                   hatch="////" if hatched else None, linewidth=0.4, zorder=3,
                   alpha=0.6 if hatched else 1.0)
            ax.text(xi, v * 1.04, f"{v:.0f}", ha="center", va="bottom", fontsize=6.5, zorder=4)
    gi = 1
    top, bottom = corfu[gi], ciel[gi]
    if not (np.isnan(top) or np.isnan(bottom)) and top > bottom > 0:
        ax.annotate("", xy=(x[gi], bottom), xytext=(x[gi], top),
                    arrowprops=dict(arrowstyle="->", color="#14532d", lw=0.9,
                                    shrinkA=0, shrinkB=0), zorder=5)
        ax.text(x[gi] - 0.3, top * 0.95, f"{top / bottom:.2f}\u00d7", ha="left", va="top",
                fontsize=7, fontweight="bold", color="#14532d", zorder=6)
    if reproduced:
        ax.text(x[1], YLIM[1] * 0.98, "from the paper, not reproduced\n(needs AWS/Azure)",
                ha="center", va="top", fontsize=6, color="0.3", style="italic")
    ax.set_ylim(*YLIM)
    ax.set_xlim(x[0] - 0.5, x[-1] + 0.62)
    ax.set_xticks(x)
    ax.set_xticklabels(GROUPS)
    ax.set_ylabel("Avg E2E (ms)")
    ax.tick_params(axis="x", length=0)
    ax.grid(axis="y", linestyle=":", linewidth=0.5, color="0.8", zorder=0)
    ax.set_axisbelow(True)


def main():
    ap = C.base_parser("fig10", __doc__, "fig10", "fig10")
    ap.add_argument("--ciel-dir", default=None,
                    help="dir with the CIEL local-disk mirror e2elatency_distribution_cloud2.csv "
                         "(default: <run-dir>/../fig07/order)")
    ap.add_argument("--paper-ciel-dir", default=os.path.join(C.EXPECTED, "fig07_08", "order"))
    args = ap.parse_args()
    C.setup_style()
    summ = C.Summary("fig10", TITLE, CLAIM)
    rows = C.rows_for(args)
    fig, axes = C.make_grid(len(rows), 1, panel_w=3.0, panel_h=2.0)
    pd_ = os.path.abspath(args.paper_dir)
    obj_corfu = C.e2e_csv(os.path.join(pd_, "object_store", "corfu"), "cloud3")
    obj_ciel = C.e2e_csv(os.path.join(pd_, "object_store", "ciel"), "cloud3")
    for r, (label, d) in enumerate(rows):
        reproduced = label == "Reproduced"
        if reproduced:
            ciel_dir = args.ciel_dir or os.path.join(os.path.dirname(d), "fig07", "order")
        else:
            ciel_dir = args.paper_ciel_dir
        summ.section(f"{label}: {d}")
        vals = bars_for(C.e2e_csv(os.path.join(d, "corfu_local"), "cloud3"),
                        C.e2e_csv(ciel_dir, "cloud2"), obj_corfu, obj_ciel, summ,
                        paper=not reproduced)
        if reproduced:
            summ.add("  (object-store bars are the paper's numbers, not reproduced)")
        draw(axes[r][0], vals, reproduced)
        C.row_title(axes[r][0], label)
    h, l = axes[-1][0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", bbox_to_anchor=(0.5, 1.0 + 0.06 / len(rows)),
               ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.92 if len(rows) == 1 else 0.96))
    summ.write(args.out, C.save(fig, args.out, "fig10"),
               output=args.output if args.run_dir else None)


if __name__ == "__main__":
    main()
