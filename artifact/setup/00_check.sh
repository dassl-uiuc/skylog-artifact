#!/bin/bash
# Step 00: every node reachable over ssh from this (control) host, passwordless sudo,
# and the inter-site RTT matrix.
source "$(dirname "$0")/lib.sh"
log "Step 00: checking ${#ALL_NODES[@]} nodes from $(hostname -s)"
hostname -I | tr ' ' '\n' | grep -qxF "$CONTROL_NODE" || \
  warn "this host is not CONTROL_NODE=$CONTROL_NODE from cluster.env; run setup and experiments from there"
on_all 'set -e; sudo -n true || { echo "no passwordless sudo"; exit 1; }
  echo "$(hostname -s) $(lsb_release -ds 2>/dev/null || head -1 /etc/os-release) cores=$(nproc) mem=$(free -g | awk "/Mem/{print \$2}")G"'

log "RTT between sites (ms, avg of 5 pings)"
declare -A rep=([clem]=${CLEM[0]} [wisc]=${WISC[0]} [utah]=${UTAH[1]})
for a in clem wisc utah; do
  line="  $a:"
  for b in clem wisc utah; do
    if [ "$a" = "$b" ]; then line+="      -"; continue; fi
    r=$(rsh "${rep[$a]}" "ping -c 5 -q ${rep[$b]} | awk -F/ '/rtt/{print \$5}'" 2>/dev/null || echo "?")
    line+=$(printf ' %6s' "${r:-?}")
  done
  echo "$line   (columns: clem wisc utah)"
done
echo "  expected: clem-wisc ~27.5, wisc-utah ~37, clem-utah ~57"
log "Step 00 OK"
