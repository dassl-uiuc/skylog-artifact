#!/bin/bash
# Shared helpers for artifact/setup/NN_*.sh. Sourced.
set -euo pipefail
SETUP_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
AE_REPO=$(cd "$SETUP_DIR/../.." && pwd)
# shellcheck source=../../scripts/common.sh
source "$AE_REPO/scripts/common.sh"

# on_all <bash script text> [nodes...]: runs the script with bash on every node (default:
# all nodes in cluster.env) in parallel; output prefixed by node; fails if any node failed.
on_all() {
  local script=$1; shift
  local nodes=("$@") n tmp failed=()
  [ ${#nodes[@]} -eq 0 ] && nodes=("${ALL_NODES[@]}")
  tmp=$(mktemp -d)
  for n in "${nodes[@]}"; do
    ( rsh "$n" "bash -s" <<< "$script" > "$tmp/$n.out" 2>&1; echo $? > "$tmp/$n.rc" ) &
  done
  wait
  for n in "${nodes[@]}"; do
    sed "s/^/  [$n] /" "$tmp/$n.out"
    [ "$(cat "$tmp/$n.rc")" = 0 ] || failed+=("$n")
  done
  rm -rf "$tmp"
  if [ ${#failed[@]} -gt 0 ]; then
    warn "failed on: ${failed[*]}"
    return 1
  fi
}
