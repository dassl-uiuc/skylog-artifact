#!/bin/bash
# Step 30: UTC everywhere and chrony synchronised. E2E latency is measured on one machine
# (producer = echo server), but throughput plots align per-second series from different
# nodes with the control host's events.csv, which needs synchronised clocks.
source "$(dirname "$0")/lib.sh"
log "Step 30: time"
on_all 'set -e
[ "$(timedatectl show -p Timezone --value)" = UTC ] || sudo timedatectl set-timezone UTC
systemctl is-active --quiet chrony || sudo systemctl enable --now chrony
off=$(chronyc tracking | awk "/System time/{print \$4}")
ms=$(awk -v o="$off" "BEGIN{printf \"%.3f\", o*1000}")
echo "tz=$(timedatectl show -p Timezone --value) chrony offset=${ms}ms"
awk -v m="$ms" "BEGIN{exit !(m < 5)}" || echo "WARNING: clock offset >= 5 ms"'
log "Step 30 OK"
