#!/bin/bash
# Runs every reproducible experiment, strictly one after another, then the plots and the
# claim check.
#
#   bash artifact/experiments/run_all.sh                 # full paper parameters, ~55 min
#   SMOKE=1 bash artifact/experiments/run_all.sh         # short sanity pass, ~30 min
#   bash artifact/experiments/run_all.sh fig09 fig12     # only these (in the order given)
#   bash artifact/experiments/run_all.sh --resume        # skip experiments that already succeeded
#   bash artifact/experiments/run_all.sh --wait          # if someone else is using the cluster, wait
#
# Options: --resume  --wait  --verbose (stream every experiment's output; default: milestones only)
#          --no-doctor (skip the preflight check)
#
# Several people may share the cluster: only one run at a time can use it. If it is busy,
# run_all.sh says who is using it and since when, and exits (or waits, with --wait).
# Set AE_USER=<your name> to be identified to the others. The previous run's final results are
# kept in artifact/results/previous_outputs/ when a new run starts.
#
# Progress: artifact/results/status.json, or one line with `bash artifact/status.sh`.
# Per-experiment logs: artifact/results/logs/<fig>.log. Final results: artifact/output/README.md.
#
# Exit code: 0 every experiment ran and every claim passes; 1 an experiment failed;
#            3 experiments ran but a claim failed or could not be checked; 4 preflight failed;
#            2 usage error / another run in progress.
# fig10 reuses fig07's SkyLog run and fig11 reuses fig09's, so keep that order.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
RESULTS=$REPO/artifact/results
LOGS=$RESULTS/logs
STATUS=$RESULTS/status.json
mkdir -p "$LOGS"

ALL=(fig07 fig08 fig09 fig11 fig10 fig12 fig13b fig13a)
# Expected durations (s), measured on the reference cluster: full run / SMOKE=1.
declare -A EXP_FULL=([fig07]=790 [fig08]=800 [fig09]=370 [fig11]=280 [fig10]=220 [fig12]=200 [fig13b]=205 [fig13a]=335)
declare -A EXP_SMOKE=([fig07]=400 [fig08]=450 [fig09]=200 [fig11]=170 [fig10]=130 [fig12]=110 [fig13b]=110 [fig13a]=180)

RESUME=0; VERBOSE=${VERBOSE:-0}; DOCTOR=1; WAIT=0; EXPS=()
for a in "$@"; do
  case "$a" in
    --resume) RESUME=1 ;;
    --verbose) VERBOSE=1 ;;
    --no-doctor) DOCTOR=0 ;;
    --wait) WAIT=1 ;;
    -h|--help) sed -n '2,20p' "$0"; exit 0 ;;
    fig*) [ -f "$HERE/$a/run.sh" ] || { echo "unknown experiment $a (known: ${ALL[*]})" >&2; exit 2; }; EXPS+=("$a") ;;
    *) echo "unknown option $a" >&2; exit 2 ;;
  esac
done
[ ${#EXPS[@]} -gt 0 ] || EXPS=("${ALL[@]}")
SMOKE=${SMOKE:-0}; export SMOKE
WHO=$(source "$HERE/lock.sh"; ae_who)

# The cluster lock, held for the whole run (the experiments see AE_LOCK_HELD=1).
# shellcheck source=lock.sh
source "$HERE/lock.sh"
ae_lock_acquire "run_all.sh ${EXPS[*]}${SMOKE:+ SMOKE=$SMOKE}" "$WAIT"

ts() { date -u +%H:%M:%S; }
say() { echo "[$(ts)] $*"; }
expected() { if [ "$SMOKE" = 1 ]; then echo "${EXP_SMOKE[$1]:-200}"; else echo "${EXP_FULL[$1]:-300}"; fi; }

declare -A ST DUR
for e in "${EXPS[@]}"; do ST[$e]=pending; DUR[$e]=0; done
if [ "$RESUME" = 1 ] && [ -f "$STATUS" ]; then
  while read -r e s d; do
    [ -n "${ST[$e]+x}" ] && [ "$s" = OK ] && { ST[$e]=OK; DUR[$e]=$d; }
  done < <(python3 - "$STATUS" "$SMOKE" <<'PY'
import json, sys
st = json.load(open(sys.argv[1]))
if str(st.get('smoke')) == sys.argv[2]:
    for x in st.get('experiments', []):
        print(x['name'], x['status'], x.get('duration_s', 0))
PY
)
fi

STARTED=$(date -u +%FT%TZ); STATE=running; CUR=""; CUR_T0=0; VERDICT=""
write_status() {
  local e first=1
  {
    printf '{\n  "state": "%s",\n  "pid": %d,\n  "who": "%s",\n  "smoke": "%s",\n  "started": "%s",\n  "updated": "%s",\n' \
      "$STATE" $$ "${WHO//\"/}" "${SMOKE//\"/}" "$STARTED" "$(date -u +%FT%TZ)"
    if [ -n "$CUR" ]; then
      printf '  "current": {"name": "%s", "started_epoch": %d, "expected_s": %d},\n' "$CUR" "$CUR_T0" "$(expected "$CUR")"
    else
      printf '  "current": null,\n'
    fi
    printf '  "verdict": "%s",\n  "experiments": [' "$VERDICT"
    for e in "${EXPS[@]}"; do
      [ $first = 1 ] || printf ','
      first=0
      printf '\n    {"name": "%s", "status": "%s", "duration_s": %d, "expected_s": %d, "log": "%s"}' \
        "$e" "${ST[$e]}" "${DUR[$e]}" "$(expected "$e")" "$LOGS/$e.log"
    done
    printf '\n  ],\n  "output": "%s"\n}\n' "$REPO/artifact/output/README.md"
  } > "$STATUS.tmp" && mv "$STATUS.tmp" "$STATUS"
}
on_exit() { if [ "$STATE" = running ]; then STATE=aborted; [ -n "$CUR" ] && ST[$CUR]=ABORTED; write_status; fi; }
trap on_exit EXIT
trap 'exit 130' INT TERM
write_status

if [ "$DOCTOR" = 1 ]; then
  say "preflight: bash artifact/doctor.sh"
  if ! bash "$REPO/artifact/doctor.sh" > "$LOGS/doctor.log" 2>&1; then
    grep -A1 '^PROBLEM' "$LOGS/doctor.log"
    say "preflight failed (full output: $LOGS/doctor.log)"
    STATE=preflight_failed; write_status; exit 4
  fi
fi

# Results of an earlier run must not be mistaken for this one's: move the previous final
# results aside (artifact/results/previous_outputs/<time>/) and start from an empty view;
# plot_all.sh rebuilds it from every complete run when the experiments are done.
OUT=$REPO/artifact/output
mkdir -p "$OUT"
if [ -f "$OUT/verdict.json" ]; then
  prev=$RESULTS/previous_outputs/$(date -u +%Y%m%dT%H%M%SZ)
  mkdir -p "$prev"
  find "$OUT" -maxdepth 1 -type f \( -name 'fig*' -o -name README.md -o -name verdict.json -o -name .incomplete \) -exec mv -t "$prev" {} +
  say "previous final results moved to $prev"
fi
find "$OUT" -maxdepth 1 -type f \( -name 'fig*' -o -name README.md -o -name verdict.json -o -name .incomplete \) -delete
printf '# Run in progress\n\nrun_all.sh started %s; results appear here when it finishes.\nProgress: `bash artifact/status.sh`\n' "$STARTED" > "$OUT/README.md"

total=0; for e in "${EXPS[@]}"; do [ "${ST[$e]}" = OK ] || total=$((total + $(expected "$e"))); done
say "running ${EXPS[*]} (SMOKE=$SMOKE), about $(( (total + 30) / 60 )) min; progress: bash artifact/status.sh"
for e in "${EXPS[@]}"; do
  if [ "${ST[$e]}" = OK ]; then say "$e: already OK, skipped (--resume)"; continue; fi
  CUR=$e; CUR_T0=$(date +%s); ST[$e]=running; write_status
  say "$e: started (expected ~$(( ($(expected "$e") + 30) / 60 )) min; log: $LOGS/$e.log)"
  if [ "$VERBOSE" = 1 ]; then
    bash "$HERE/$e/run.sh" 2>&1 | tee "$LOGS/$e.log"; rc=${PIPESTATUS[0]}
  else
    bash "$HERE/$e/run.sh" > "$LOGS/$e.log" 2>&1; rc=$?
  fi
  DUR[$e]=$(( $(date +%s) - CUR_T0 ))
  if [ $rc = 0 ]; then
    ST[$e]=OK; say "$e: OK in ${DUR[$e]} s"
  else
    ST[$e]=FAILED; say "$e: FAILED (exit $rc) after ${DUR[$e]} s; last errors:"
    grep -E '^!!! ' "$LOGS/$e.log" | tail -5 | sed 's/^/    /'
    say "    full log: $LOGS/$e.log  (the cluster was torn down; bash artifact/reset.sh if in doubt)"
  fi
  CUR=""; write_status
done

say "plots: artifact/plots/plot_all.sh (log: $LOGS/plots.log)"
bash "$REPO/artifact/plots/plot_all.sh" > "$LOGS/plots.log" 2>&1 || say "plotting reported a problem (see $LOGS/plots.log)"
echo
python3 "$REPO/artifact/check/check.py"; crc=$?
VERDICT=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["verdict"])' "$REPO/artifact/output/verdict.json" 2>/dev/null || echo unknown)

echo
echo "================ summary ================"
rc=0
for e in "${EXPS[@]}"; do
  printf '  %-10s %-8s %5ss   log: %s\n' "$e" "${ST[$e]}" "${DUR[$e]}" "$LOGS/$e.log"
  [ "${ST[$e]}" = OK ] || rc=1
done
echo "  claims: $VERDICT"
echo "  final results (figures + numbers): $REPO/artifact/output/README.md"
echo "  raw run data (debugging):          $RESULTS/"
if [ $rc = 0 ] && [ $crc != 0 ]; then rc=3; fi
if [ $rc = 0 ]; then STATE=done; else STATE=failed; fi
write_status
exit $rc
