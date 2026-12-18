#!/bin/bash
# Preflight check of the cluster before (or after) running experiments. Read-only: it changes
# nothing. Prints one line per problem, each with the command that fixes it, and a final
# DOCTOR: OK / DOCTOR: PROBLEMS line.
#
#   bash artifact/doctor.sh          # ~10 s
#
# Exit code: 0 ready to run; 1 problems found.
set -uo pipefail
REPO=$(cd "$(dirname "$0")/.." && pwd)
# shellcheck source=../scripts/common.sh
source "$REPO/scripts/common.sh"

problems=0
prob() { echo "PROBLEM: $1"; echo "    fix: $2"; problems=$((problems + 1)); }
ok() { echo "ok:      $*"; }

# --- control host ---------------------------------------------------------------------
if hostname -I | tr ' ' '\n' | grep -qxF "$CONTROL_NODE"; then ok "this host is CONTROL_NODE ($CONTROL_NODE)"
else prob "this host is not CONTROL_NODE=$CONTROL_NODE (artifact/config/cluster.env)" \
          "run every artifact command on $CONTROL_NODE, or set the site arrays in cluster.env to your nodes"; fi
[ ${#ALL_NODES[@]} -eq 18 ] && ok "cluster.env lists 18 nodes" || \
  prob "cluster.env lists ${#ALL_NODES[@]} nodes, expected 18 (6 per site)" "edit CLEM/WISC/UTAH in artifact/config/cluster.env"

if [ -f "$REPO/target/skylog-1.0-all.jar" ] && [ -f "$REPO/target/skylog-1.0-admin.jar" ]; then
  local_sha=$(cd "$REPO" && sha256sum target/skylog-1.0-all.jar target/skylog-1.0-admin.jar | awk '{print $1}' | paste -sd' ')
  ok "jars built"
else
  local_sha=""
  prob "jars not built" "bash artifact/setup/all.sh 50 60"
fi
[ -x "$REPO/artifact/.venv/bin/python" ] && ok "plot venv present" || \
  prob "plot venv missing (artifact/.venv)" "bash artifact/setup/all.sh 70"
free_gb=$(df -BG --output=avail "$REPO" | tail -1 | tr -dc 0-9)
[ "${free_gb:-0}" -ge 5 ] && ok "control host: ${free_gb} GB free for results" || \
  prob "control host: only ${free_gb} GB free under $REPO" "delete old runs in artifact/results/*/.old/"

# shellcheck source=experiments/lock.sh
source "$REPO/artifact/experiments/lock.sh"
running=0
if ae_lock_busy && [ "${AE_LOCK_HELD:-0}" != 1 ]; then
  echo "note:    $(ae_lock_holder | head -1)"
  echo "         Do not start a run until it finishes; checks below may show its processes."
  running=1
fi

# The controller (AdminServer, on this host) starts order replicators over ssh, non-interactively.
if ssh "${SSH_OPTS[@]}" "$SSH_USER@$REPLICATOR_NODE" true </dev/null >/dev/null 2>&1; then
  ok "this host can ssh to the replicator node ($REPLICATOR_NODE) non-interactively"
else
  prob "this host cannot ssh to the replicator node $REPLICATOR_NODE without a prompt" \
       "make sure your ssh key for the nodes is loaded (ssh-add) or is the default key in ~/.ssh"
fi

# --- every node, in parallel ------------------------------------------------------------
tmp=$(mktemp -d)
probe='sudo -n true 2>/dev/null && echo sudo=1 || echo sudo=0
echo java=$(java -version 2>&1 | head -1 | grep -o "\"[0-9]*" | tr -d "\"")
{ mountpoint -q /data || [ -d /data -a -w /data ]; } && echo data=1 || echo data=0
echo free=$(df -BG --output=avail /data 2>/dev/null | tail -1 | tr -dc 0-9)
echo offset_ms=$(chronyc tracking 2>/dev/null | awk "/System time/{printf \"%.3f\", \$4*1000}")
echo sha=$(cd '"$SKYLOG_HOME"' 2>/dev/null && sha256sum target/skylog-1.0-all.jar target/skylog-1.0-admin.jar 2>/dev/null | awk "{print \$1}" | paste -sd" ")
[ -f '"$SKYLOG_HOME"'/conf/clouds_admin.yml ] && echo conf=1 || echo conf=0
echo procs=$(pgrep -fc "[o]rg.dassl.skylog|[s]kylog-1.0-admin.jar|[k]afka.Kafka|[Q]uorumPeerMain" || true)
echo rmem=$(sysctl -n net.core.rmem_max)'
for n in "${ALL_NODES[@]}"; do
  ( timeout 20 ssh "${SSH_OPTS[@]}" "$SSH_USER@$n" "bash -s" <<< "$probe" > "$tmp/$n" 2>/dev/null || echo "ssh=0" > "$tmp/$n" ) &
done
wait
declare -A bad
add() { bad[$1]="${bad[$1]:-} $2"; }
for n in "${ALL_NODES[@]}"; do
  unset -v sudo java data free offset_ms sha conf procs rmem ssh
  # shellcheck disable=SC1090
  source <(grep -E '^[a-z_]+=' "$tmp/$n" | sed 's/=\(.*\)/="\1"/')
  if [ "${ssh:-1}" = 0 ]; then add ssh "$n"; continue; fi
  [ "${sudo:-0}" = 1 ] || add sudo "$n"
  [ "${java:-0}" = 17 ] || add java "$n"
  [ "${data:-0}" = 1 ] || add data "$n"
  [ "${free:-0}" -ge 20 ] 2>/dev/null || add free "$n"
  awk -v o="${offset_ms:-99}" 'BEGIN{exit !(o < 5 && o > -5)}' || add clock "$n"
  [ -n "$local_sha" ] && [ "${sha:-}" != "$local_sha" ] && add jar "$n"
  [ "${conf:-0}" = 1 ] || add conf "$n"
  [ "${procs:-0}" = 0 ] || add procs "$n"
  [ "${rmem:-0}" -ge 8388608 ] 2>/dev/null || add rmem "$n"
done
rm -rf "$tmp"

chk() { # <key> <ok text> <problem text> <fix>
  if [ -n "${bad[$1]:-}" ]; then prob "$3 on:${bad[$1]}" "$4"; else ok "$2"; fi
}
N=${#ALL_NODES[@]}
chk ssh   "all $N nodes reachable over ssh" "unreachable over ssh (20 s timeout)" "check the nodes are up and your key is loaded (ssh-add); IPs in artifact/config/cluster.env"
chk sudo  "passwordless sudo on all nodes" "no passwordless sudo" "CloudLab grants it to the experiment's users; log in as one of them"
chk java  "Java 17 on all nodes" "Java 17 missing" "bash artifact/setup/all.sh 10"
chk data  "/data present on all nodes" "/data missing or not writable" "bash artifact/setup/all.sh 20"
chk free  ">= 20 GB free on /data everywhere" "less than 20 GB free on /data" "bash artifact/reset.sh --wipe-data"
chk clock "clocks within 5 ms (chrony)" "clock offset >= 5 ms (chrony)" "bash artifact/setup/all.sh 30"
chk rmem  "socket buffer limit 8 MB on all nodes" "socket buffer limit below 8 MB" "bash artifact/setup/all.sh 35"
chk jar   "all nodes run the local build" "jars differ from the local build (or missing)" "bash artifact/setup/all.sh 50 60"
chk conf  "generated configuration on all nodes" "generated configuration missing" "bash artifact/setup/all.sh 60"
if [ "$running" = 0 ]; then
  chk procs "no leftover SkyLog/Kafka/ZooKeeper processes" "leftover SkyLog/Kafka/ZooKeeper processes" "bash artifact/reset.sh"
fi

echo
if [ $problems -eq 0 ]; then echo "DOCTOR: OK (ready to run experiments)"; exit 0
else echo "DOCTOR: PROBLEMS ($problems); apply the fixes above, then re-run bash artifact/doctor.sh"; exit 1; fi
