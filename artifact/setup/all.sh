#!/bin/bash
# One-shot, idempotent environment setup. Run on the control host (CONTROL_NODE in
# artifact/config/cluster.env):
#     bash artifact/setup/all.sh            # all steps
#     bash artifact/setup/all.sh 50 60      # only build + deploy (e.g. after a code change)
# Steps: 00 check ssh/sudo/RTT, 10 packages, 20 /data, 30 time, 35 socket buffers, 40 Kafka, 50 build,
#        60 deploy jars+scripts+conf, 70 python venv for plots.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
steps=("$@")
[ ${#steps[@]} -gt 0 ] || steps=(00 10 20 30 35 40 50 60 70)
for s in "${steps[@]}"; do
  f=$(ls "$HERE"/"$s"_*.sh 2>/dev/null | head -1 || true)
  [ -n "$f" ] || { echo "no setup step $s" >&2; exit 2; }
  echo "================ $(basename "$f")"
  bash "$f"
done
echo "================ setup complete"
