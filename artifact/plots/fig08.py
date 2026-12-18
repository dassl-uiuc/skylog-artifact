#!/usr/bin/env python3
"""Figure 8: e2e latency CDF of the migrating application, (a) pre-move, (b) post-move.

Reads <dir>/{order,data}/e2elatency_distribution_cloud2.csv (pre-move reader
at cloud2) and ..._cloud3.csv (post-move reader at cloud3; in data/MM mode it
still reads remotely from cloud2).  Its own run (Figure 7 has a separate one).
With --run-dir, the reproduced CDFs are drawn above the paper's CDFs (from the
percentile tables in artifact/expected/fig07_08).
"""
import os

import common as C
from fig07 import draw_cdf_panel, record_cdfs

TITLE = "migrating application e2e latency CDF, pre/post move"
CLAIM = ("before the move CIEL is lower (parallel durability); after the move CIEL avoids "
         "remote reads -> 2.2x lower median (45 vs 100 ms).")

PANELS = [
    # cloud, title, xlim, markevery, metric prefix
    ("cloud2", "(a) Pre Move", (0, 100), 18, "Pre-move "),
    ("cloud3", "(b) Post Move", (0, 200), None, "Post-move "),
]


def main():
    ap = C.base_parser("fig08", __doc__, "fig08", "fig07_08")
    args = ap.parse_args()
    C.setup_style()
    rows = C.rows_for(args)
    s = C.Summary("fig08", TITLE, CLAIM)
    fig, axes = C.make_grid(len(rows), 2, panel_w=2.9, panel_h=1.7)
    for r, (label, d) in enumerate(rows):
        s.section(f"{label}: {d}")
        for c, (cloud, title, xlim, markevery, prefix) in enumerate(PANELS):
            ax = axes[r][c]
            s.add(f" {title} ({cloud})")
            series = [
                (C.e2e_csv(os.path.join(d, "order"), cloud), "CIEL", C.C_CIEL_MIRROR, "o",
                 True, markevery, "-"),
                (C.e2e_csv(os.path.join(d, "data"), cloud), "MM", C.C_MM_MIRROR, "s",
                 True, markevery, "-"),
            ]
            if not any(os.path.exists(x[0]) for x in series):
                C.missing_panel(ax, f"no {cloud} data")
            else:
                dfs = {}
                draw_cdf_panel(ax, series, d, s, ("CIEL", "MM"), dfs)
                record_cdfs(s, dfs, label == C.PAPER, prefix, ratio=("CIEL", "MM"))
            ax.set_xlim(*xlim)
            if c == 1:
                ax.set_ylabel("")
            if r < len(rows) - 1:
                ax.set_xlabel("")
            C.row_title(ax, f"{label}: {title}")
    h, l = axes[-1][0].get_legend_handles_labels()
    fig.legend(h, l, loc="upper center", bbox_to_anchor=(0.5, 1.0 + 0.06 / len(rows)),
               ncol=2, frameon=False)
    fig.tight_layout(rect=(0, 0, 1, 0.93 if len(rows) == 1 else 0.96))
    s.write(args.out, C.save(fig, args.out, "fig08"),
            output=args.output if args.run_dir else None)


if __name__ == "__main__":
    main()
