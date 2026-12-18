#!/usr/bin/env python3
"""Write <output>/README.md: one section per figure with the paper claim, the
reproduced figure and its final numbers (<fig>.csv).  Called by plot_all.sh
after the figure scripts have filled the output directory."""
import argparse
import csv
import datetime
import importlib
import os

FIGURES = [
    # module, heading, experiments that produce it (run_all.sh arguments)
    ("fig07", "Figure 7: static e2e latency (Kafka)", "fig07"),
    ("fig08", "Figure 8: migrating application e2e latency", "fig08"),
    ("fig09", "Figure 9: move with a failed client", "fig09"),
    ("fig10", "Figure 10: mean mirror e2e latency vs MC-Corfu", "fig07 fig10"),
    ("fig11", "Figure 11: reconfiguration vs MC-Corfu seal", "fig09 fig11"),
    ("fig12", "Figure 12: cloud outage", "fig12"),
    ("fig13", "Figure 13: component failures", "fig13b fig13a"),
]


def smoke_runs(output):
    """{figure: [run dirs with SMOKE=1 in params.env]} for the figures plot_all.sh drew
    (run dirs per figure from <output>/.runs)."""
    out = {}
    path = os.path.join(output, ".runs")
    if not os.path.exists(path):
        return out
    with open(path) as fh:
        for line in fh:
            fig, *dirs = line.rstrip("\n").split("\t")
            for d in dirs:
                try:
                    with open(os.path.join(d, "params.env")) as pf:
                        if any(l.strip() == "SMOKE=1" for l in pf):
                            out.setdefault(fig, []).append(d)
                except OSError:
                    pass
    return out


def md_escape(text: str) -> str:
    return text.replace("|", "\\|")


def table(path: str) -> list[str]:
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    out = ["| Metric | Reproduced | Paper | Unit |", "|---|---:|---:|---|"]
    for r in rows:
        out.append("| " + " | ".join(md_escape(r[k]) for k in
                                      ("metric", "reproduced", "paper", "unit")) + " |")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("output", help="clean output directory (e.g. artifact/output)")
    args = ap.parse_args()
    out = args.output
    have = [f for f in FIGURES if os.path.exists(os.path.join(out, f"{f[0]}.png"))]
    missing = [f for f in FIGURES if f not in have]

    lines = ["# SkyLog artifact: reproduced results", "",
             f"Generated {datetime.datetime.now().strftime('%Y-%m-%d %H:%M')} by "
             "`artifact/plots/plot_all.sh`.", "",
             "Each figure shows the reproduced run; for the latency figures (Fig 7, 8, 10) the "
             "paper's data are drawn in a separate panel below it, with the same axis ranges. "
             "`figNN.csv` holds the final numbers (reproduced vs paper), `figNN_cdf.csv` the plotted latency distributions "
             "as percentile tables (ms). Absolute numbers depend on the nodes and WAN paths; "
             "the shapes and ratios are what the paper claims.", ""]
    smoke = {f: d for f, d in smoke_runs(out).items() if f in {h[0] for h in have}}
    if smoke:
        lines[2:2] = ["> **SMOKE runs:** drawn from SMOKE=1 (shortened) runs, not the paper's "
                      "configuration: " + ", ".join(sorted(smoke)) + ". Their numbers and claim "
                      "results are indicative only; run without SMOKE=1 for the full "
                      "experiments.", ""]
    reasons = {}
    inc = os.path.join(out, ".incomplete")
    if os.path.exists(inc):
        with open(inc) as fh:
            for line in fh:
                fig, _, why = line.strip().partition(" ")
                reasons[fig] = why
    if missing:
        lines.append("**Missing figures** (their experiments were not run, or failed; results of "
                     "a failed run are never shown). Re-run with:")
        lines.append("")
        lines.extend(f"* {h}: {reasons.get(m, 'not run')} -- `bash artifact/experiments/run_all.sh {e}`"
                     for m, h, e in missing)
        lines.append("")
    vpath = os.path.join(out, "verdict.json")
    if os.path.exists(vpath):
        import json
        with open(vpath) as fh:
            v = json.load(fh)
        lines += [f"## Claim check: {v['verdict']}", "",
                  f"{v['passed']} pass, {v['failed']} fail, {v['not_run']} not run "
                  "(`artifact/check/check.py`; criteria in `artifact/check/claims.json`).", "",
                  "| | Claim | Reproduced | Expected | Paper |", "|---|---|---:|---|---|"]
        for c in v["claims"]:
            val = "-" if c["value"] is None else f"{c['value']:g} {c['unit']}".strip()
            lines.append(f"| {c['status']} | {md_escape(c['claim'])} ({c['figure']}) | {val} | "
                         f"{md_escape(c['expected'])} | {md_escape(c['paper'])} |")
        lines.append("")
    lines.append("Contents: " + ", ".join(f"[{h.split(':')[0]}](#{m})" for m, h, _ in have))
    lines.append("")

    for mod, heading, _ in have:
        m = importlib.import_module(mod)
        tag = " (SMOKE: short run)" if mod in smoke else ""
        lines += [f'<a id="{mod}"></a>', "", f"## {heading}{tag}", "",
                  f"**Paper claim:** {m.CLAIM[0].upper() + m.CLAIM[1:]}", "",
                  f"![{heading}]({mod}.png)", ""]
        links = [f"[PDF]({mod}.pdf)", f"[{mod}.csv]({mod}.csv)"]
        if os.path.exists(os.path.join(out, f"{mod}_cdf.csv")):
            links.append(f"[{mod}_cdf.csv]({mod}_cdf.csv) (percentiles)")
        lines += [" · ".join(links), ""]
        csv_path = os.path.join(out, f"{mod}.csv")
        if os.path.exists(csv_path):
            lines += table(csv_path) + [""]

    with open(os.path.join(out, "README.md"), "w") as f:
        f.write("\n".join(lines))
    print(f"index: {len(have)} figure(s), {len(missing)} missing")


if __name__ == "__main__":
    main()
