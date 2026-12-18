#!/bin/bash
# shellcheck disable=SC2034
# Shared driver framework for artifact/experiments/figNN/run.sh. Sourced, not executed.
#
# Lifecycle of every run.sh:
#   ae_begin <fig> <run>        lock, results dir, events.csv, EXIT trap
#   param VAR default ...       paper defaults, overridable from the environment
#   ae_conf [gen_conf args]     generate build/conf and push it to every node
#   ae_prepare                  stop everything, wipe per-run files on every node
#   ... experiment ...
#   ae_finish                   collect, tear down, print summary
# If anything fails (or Ctrl-C), the EXIT trap collects what exists and tears down.

set -euo pipefail

AE_EXP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
AE_REPO=$(cd "$AE_EXP_DIR/../.." && pwd)
# shellcheck source=../../scripts/common.sh
source "$AE_REPO/scripts/common.sh"

# shellcheck source=lock.sh
source "$AE_EXP_DIR/lock.sh"
AE_PARAMS=()
AE_DONE=0
AE_USES_CORFU=${AE_USES_CORFU:-0}
PARTICIPANTS=()

# smoke <full> <smoke>: pick a value depending on SMOKE=1.
smoke() { if [ "${SMOKE:-0}" = "1" ]; then echo "$2"; else echo "$1"; fi; }

# param <VAR> <default>: VAR keeps its environment value if set, else gets the default.
param() {
  if [ -z "${!1+x}" ]; then printf -v "$1" '%s' "$2"; fi
  AE_PARAMS+=("$1")
}

ae_begin() { # <fig> <run>
  AE_FIG=$1; AE_RUN=$2
  ae_lock_acquire "experiment $AE_FIG/$AE_RUN"
  [ "$(hostname -I 2>/dev/null | tr ' ' '\n' | grep -cxF "$CONTROL_NODE")" -ge 1 ] || \
    warn "this host is not CONTROL_NODE ($CONTROL_NODE); the AdminServer needs ssh keys to reach the replicator node"
  RUN_DIR=$RESULTS_ROOT/$AE_FIG/$AE_RUN
  if [ -d "$RUN_DIR" ]; then
    local old
    old=$RESULTS_ROOT/$AE_FIG/.old/$AE_RUN-$(date -u +%Y%m%dT%H%M%S)
    mkdir -p "$(dirname "$old")"
    mv "$RUN_DIR" "$old"
    log "previous results moved to $old"
  fi
  mkdir -p "$RUN_DIR"
  EVENTS_CSV=$RUN_DIR/events.csv
  echo "event,epoch_ms,note" > "$EVENTS_CSV"
  AE_T0=$(date +%s)
  trap ae_on_exit EXIT
  trap 'exit 130' INT TERM
  log "=== $AE_FIG/$AE_RUN  (SMOKE=${SMOKE:-0})  results -> $RUN_DIR"
}

ae_write_params() {
  local v
  {
    echo "# $AE_FIG/$AE_RUN  $(date -u +%FT%TZ)  git=$(git -C "$AE_REPO" rev-parse --short HEAD 2>/dev/null || echo ?)"
    echo "SMOKE=${SMOKE:-0}"
    for v in "${AE_PARAMS[@]}"; do printf '%s=%q\n' "$v" "${!v}"; done
    printf 'ACTIVE_CLOUDS=%q\n' "$ACTIVE_CLOUDS"
    printf 'PRODUCER_NODES=%q\n' "${PRODUCER_NODES[*]}"
    printf 'ECHO_NODE=%q\n' "$ECHO_NODE"
    printf 'PARTICIPANTS=%q\n' "${PARTICIPANTS[*]}"
  } > "$RUN_DIR/params.env"
}

# ae_conf [gen_conf.sh args]: generate conf for this run and push it everywhere.
ae_conf() {
  bash "$AE_REPO/artifact/config/gen_conf.sh" "$@"
  push_conf
  cp -r "$AE_REPO/build/conf" "$RUN_DIR/conf"
}

ae_prepare() {
  ae_write_params
  cluster_reset
  if [ "$AE_USES_CORFU" = "1" ]; then stop_corfu_cluster; fi
  clean_run_files
}

ae_teardown() {
  log "Tearing down"
  if [ "$AE_USES_CORFU" = "1" ]; then stop_corfu_cluster || true; fi
  cluster_reset || true
  # Corfu runs remount /data without barriers; restore ext4 defaults so later Kafka runs
  # are measured as in the paper.
  if [ "${AE_REMOUNTED:-0}" = "1" ]; then
    CORFU_MOUNT_OPTS="barrier,commit=5" prepare_storage_mounts || warn "could not restore /data mount options"
  fi
}

ae_collect() {
  local nodes
  readarray -t nodes < <(uniq_nodes "${PARTICIPANTS[@]}" "$CONTROL_NODE" "${PRODUCER_NODES[@]}")
  collect_all "$RUN_DIR" "${nodes[@]}"
}

ae_on_exit() {
  local rc=$?
  if [ "$AE_DONE" = "1" ]; then exit "$rc"; fi
  trap - EXIT
  warn "$AE_FIG/$AE_RUN FAILED (exit $rc) -- collecting partial results and tearing down"
  event failed "exit=$rc" || true
  ae_collect || true
  ae_teardown || true
  warn "partial results in $RUN_DIR"
  exit "$rc"
}

# ae_finish [summary function]
ae_finish() {
  event run_end
  # Results missing from a node make the run incomplete: fail it rather than plot partial data.
  ae_collect || { event failed "collection incomplete"; AE_DONE=1; ae_teardown; return 1; }
  ae_teardown
  AE_DONE=1
  echo
  echo "=================================================================="
  echo " $AE_FIG/$AE_RUN finished in $(( $(date +%s) - AE_T0 )) s"
  echo " results: $RUN_DIR"
  echo "=================================================================="
  if [ -n "${1:-}" ]; then "$1" || warn "summary failed"; fi
  # A run counts as complete (for the plots and the claim check) when events.csv has run_end
  # and no "failed" event.
  ae_sanity || { event failed "sanity check"; return 1; }
}

# Fails the run (non-zero exit) unless every producer finished cleanly.
ae_sanity() {
  local f ok=0
  for f in "$RUN_DIR"/sky_producer_*.log; do
    [ -e "$f" ] || { warn "no producer log collected"; return 1; }
    grep -q "FINAL RESULTS" "$f" || { warn "$(basename "$f"): no FINAL RESULTS line (producer did not finish cleanly)"; ok=1; }
  done
  return $ok
}

# --- Summary helpers (artifact/experiments/summarize.py) --------------------------------
summ_producer() {
  local f
  for f in "$RUN_DIR"/sky_producer_*.log; do
    [ -e "$f" ] || continue
    echo " producer $(basename "$f" .log | sed 's/sky_producer_//'): $(grep -A1 'FINAL RESULTS' "$f" | tail -1)"
  done
}
summ_e2e()      { python3 "$AE_EXP_DIR/summarize.py" e2e "$RUN_DIR"; }
summ_tput_gap() { python3 "$AE_EXP_DIR/summarize.py" tput "$RUN_DIR"; }
summ_events()   { python3 "$AE_EXP_DIR/summarize.py" events "$EVENTS_CSV"; }
