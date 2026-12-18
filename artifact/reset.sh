#!/bin/bash
# Brings the cluster back to a clean idle state after an interrupted or failed run. Safe to
# run at any time and repeatedly; it never touches artifact/results or artifact/output.
#
#   bash artifact/reset.sh               # stop every experiment process, everywhere
#   bash artifact/reset.sh --wipe-data   # also delete Kafka/ZooKeeper/Corfu data and run files on the nodes
#   bash artifact/reset.sh --force       # even if a run still holds the cluster (see below)
#
# If a run still holds the cluster (possibly someone else's), reset.sh refuses and says whose
# it is: resetting would kill that run. Use --force only if you are sure it is dead or yours.
#
# What it does: stops experiment drivers on this host (run_all.sh, figNN/run.sh), then on every
# node stops SkyLog/Corfu JVMs, the AdminServer, Kafka and ZooKeeper, and restores the default
# /data mount options (the MC-Corfu experiments change them).
set -uo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source=../scripts/common.sh
source "$REPO/scripts/common.sh"
# shellcheck source=experiments/lock.sh
source "$REPO/artifact/experiments/lock.sh"
WIPE=0; FORCE=0
for a in "$@"; do
  case "$a" in
    --wipe-data) WIPE=1 ;;
    --force) FORCE=1 ;;
    -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
    *) echo "unknown option: $a" >&2; exit 2 ;;
  esac
done
if ae_lock_busy && [ "$FORCE" = 0 ]; then
  ae_lock_holder >&2
  echo "Not resetting: that would kill the run above. Wait for it (bash artifact/status.sh), or," >&2
  echo "if you are sure it is dead or yours: bash artifact/reset.sh --force" >&2
  exit 2
fi

log "Stopping experiment drivers on this host"
pkill -f '[a]rtifact/experiments/run_all.sh' 2>/dev/null || true
pkill -f '[a]rtifact/experiments/fig[0-9a-z_]*/run.sh' 2>/dev/null || true
sleep 2
pkill -9 -f '[a]rtifact/experiments/run_all.sh' 2>/dev/null || true
pkill -9 -f '[a]rtifact/experiments/fig[0-9a-z_]*/run.sh' 2>/dev/null || true

log "Stopping Corfu servers"
for n in "${ALL_NODES[@]}"; do
  rsh "$n" "cd $SKYLOG_HOME 2>/dev/null && CORFU_DATA_DIR='$CORFU_DATA_DIR' bash scripts/stop_corfu.sh" >/dev/null 2>&1 &
done
wait
cluster_reset

log "Restoring /data mount options (barrier,commit=5)"
CORFU_MOUNT_OPTS="barrier,commit=5" prepare_storage_mounts "${ALL_NODES[@]}" >/dev/null 2>&1 || \
  warn "could not remount /data on some node (harmless if /data is not ext4)"

if [ "$WIPE" = 1 ]; then
  log "Wiping Kafka/ZooKeeper/Corfu data and run files"
  for n in "${ALL_NODES[@]}"; do
    rsh "$n" "sudo rm -rf $DATA_DIR $ZOOKEEPER_DATA_DIR $ADMIN_ZK_DATA_DIR $CORFU_DATA_DIR $LOG_DIR/*; true" &
  done
  wait
  clean_run_files
fi

left=0
for n in "${ALL_NODES[@]}"; do
  c=$(rsh "$n" "pgrep -fc '[o]rg.dassl.skylog|[s]kylog-1.0-admin.jar|[k]afka.Kafka|[Q]uorumPeerMain' || true" 2>/dev/null)
  [ "${c:-0}" = 0 ] || { warn "$n still has $c experiment processes"; left=1; }
done
if [ $left = 0 ]; then echo "RESET: done (cluster idle). Next: bash artifact/doctor.sh"; exit 0
else echo "RESET: some processes survived; run bash artifact/reset.sh again"; exit 1; fi
