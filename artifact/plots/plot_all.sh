#!/usr/bin/env bash
# Regenerate all artifact figures (Fig 7 w/o Inkless, 8, 9, 10, 11, 12, 13).
#
#   plot_all.sh                 reproduced figures from artifact/results/figNN.
#                               Fig 7, 8, 10 (latency CDFs) show "Reproduced"
#                               above "Paper" (paper percentile tables in
#                               artifact/expected/); Fig 9, 11, 12, 13 show the
#                               reproduced run only (skipped if not run yet).
#   plot_all.sh --paper-only    only the paper's latency CDFs (Fig 7, 8, 10),
#                               no cluster run needed
#   options: --results DIR (default artifact/results)
#            --output DIR (default artifact/output; not written with --paper-only)
#            --out DIR (default <results>/plots, or <results>/plots_paper with --paper-only)
#
# Final results (open artifact/output/README.md): figNN.{png,pdf}, figNN.csv (final
# numbers, reproduced vs paper), figNN_cdf.csv (latency percentiles, Fig 7/8/10) for
# every figure with reproduced results.  The detailed diagnostics (file names,
# event sources) are printed and written to <out>/figNN_summary.txt.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ARTIFACT="$(dirname "$HERE")"
RESULTS="$ARTIFACT/results"
OUT=""
OUTPUT="$ARTIFACT/output"
PAPER_ONLY=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --paper-only) PAPER_ONLY=1 ;;
    --results) RESULTS="$(cd "$2" && pwd)"; shift ;;
    --out) OUT="$(realpath -m "$2")"; shift ;;
    --output) OUTPUT="$(realpath -m "$2")"; shift ;;
    -h|--help) sed -n '2,19p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
  shift
done
if [[ $PAPER_ONLY -eq 1 ]]; then OUT="${OUT:-$RESULTS/plots_paper}"; else OUT="${OUT:-$RESULTS/plots}"; fi

PY="$ARTIFACT/.venv/bin/python"
if [[ ! -x "$PY" ]]; then
  if python3 -c 'import matplotlib, pandas, numpy' 2>/dev/null; then
    PY=python3
  else
    echo "No Python with matplotlib/pandas/numpy. Create the venv:" >&2
    echo "  python3 -m venv $ARTIFACT/.venv && $ARTIFACT/.venv/bin/pip install -r $HERE/requirements.txt" >&2
    exit 1
  fi
fi
mkdir -p "$OUT"
OUTPUT_ARGS=()
if [[ $PAPER_ONLY -eq 0 ]]; then
  # start from a clean output dir so figures that are no longer produced do not linger
  mkdir -p "$OUTPUT"
  find "$OUTPUT" -maxdepth 1 -type f \( -name 'fig*.png' -o -name 'fig*.pdf' -o -name 'fig*.csv' \
    -o -name README.md \) -delete
  OUTPUT_ARGS=(--output "$OUTPUT")
fi

# --run-dir argument for a CDF figure if its reproduced results exist (and not --paper-only)
run_arg() {
  local d="$RESULTS/$1"
  if [[ $PAPER_ONLY -eq 0 && -d "$d" ]] && [[ -n "$(ls -A "$d" 2>/dev/null)" ]]; then
    echo "--run-dir $d"
  fi
}

# A run directory is complete when its events.csv has run_end and no "failed" event (written
# by artifact/experiments/lib.sh). Figures are drawn only from complete runs, so a failed
# experiment's partial data never reaches artifact/output/ or the claim check.
complete() {
  local ev="$RESULTS/$1/events.csv"
  [[ -f "$ev" ]] && grep -q '^run_end,' "$ev" && ! grep -q '^failed,' "$ev"
}
INCOMPLETE="$OUTPUT/.incomplete"
# .runs: "<fig>\t<run dir>..." (tab-separated) for every figure drawn, so make_index.py and
# check.py can read each run's params.env and label figures drawn from SMOKE=1 runs.
RUNS="$OUTPUT/.runs"
if [[ $PAPER_ONLY -eq 0 ]]; then : > "$INCOMPLETE"; : > "$RUNS"; fi
# need <fig> <run dir>...: true if every run dir is complete; otherwise records why.
need() {
  local fig=$1 d bad=(); shift
  [[ $PAPER_ONLY -eq 1 ]] && return 0
  for d in "$@"; do
    if [[ ! -d "$RESULTS/$d" ]]; then bad+=("$d (not run)")
    elif ! complete "$d"; then bad+=("$d (failed or interrupted)"); fi
  done
  if [[ ${#bad[@]} -gt 0 ]]; then
    echo "$fig ${bad[*]}" >> "$INCOMPLETE"
    echo "=== $fig skipped: ${bad[*]} ==="; echo
    return 1
  fi
  { printf '%s' "$fig"; for d in "$@"; do printf '\t%s' "$RESULTS/$d"; done; echo; } >> "$RUNS"
}

status=0
plot() {
  local script="$1"; shift
  echo "=== $script $* ==="
  if ! (cd "$HERE" && "$PY" "$script" --out "$OUT" ${OUTPUT_ARGS[@]+"${OUTPUT_ARGS[@]}"} "$@"); then
    echo "!!! $script failed" >&2
    status=1
  fi
  echo
}

# Latency CDFs: reproduced (if present) vs paper.
# shellcheck disable=SC2046
need fig07 fig07/order fig07/data && plot fig07.py $(run_arg fig07)
# shellcheck disable=SC2046
need fig08 fig08/order fig08/data && plot fig08.py $(run_arg fig08)
# Fig 10's CIEL local-disk bar is the Fig 7 mirror (results/fig07/order).
# shellcheck disable=SC2046
need fig10 fig10/corfu_local fig07/order && plot fig10.py $(run_arg fig10)

# Throughput-vs-time figures: reproduced runs only.
if [[ $PAPER_ONLY -eq 0 ]]; then
  need fig09 fig09/fuzzy fig09/seal && plot fig09.py --run-dir "$RESULTS/fig09"
  # Fig 11's CIEL line is the Fig 9 fuzzy run (results/fig09/fuzzy).
  need fig11 fig11/corfu_move fig09/fuzzy && plot fig11.py --run-dir "$RESULTS/fig11"
  need fig12 fig12/outage && plot fig12.py --run-dir "$RESULTS/fig12"
  need fig13 fig13a/nofail fig13a/fail fig13b/replicator_fail && \
    plot fig13.py --run-dir "$RESULTS/fig13a" --run-dir-b "$RESULTS/fig13b"
fi

echo "Diagnostic figures and *_summary.txt in $OUT"
if [[ $PAPER_ONLY -eq 0 ]]; then
  rm -f "$OUTPUT/verdict.json"
  echo "=== claim check ==="
  python3 "$ARTIFACT/check/check.py" --output "$OUTPUT" || true   # its verdict is reported, not fatal here
  echo
  (cd "$HERE" && "$PY" make_index.py "$OUTPUT") || status=1
  echo "Final results (figures + numbers): $OUTPUT/README.md"
fi
exit $status
