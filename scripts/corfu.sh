#!/bin/bash
# shellcheck disable=SC2029
# MC-Corfu baseline (Fig 10, Fig 11): topology, cluster lifecycle, reconfiguration.
# Sourced by scripts/common.sh (needs cluster.env, rsh, wait_for_port, ...).
if [ -z "${SKYLOG_HOME:-}" ]; then
  echo "scripts/corfu.sh: source scripts/common.sh instead; it pulls this in." >&2
  return 1 2>/dev/null || exit 1
fi

CORFU_GRPC_PORT=9700
CORFU_RAFT_PORT=9701
CORFU_SEQ_PORT=9600
CORFU_DATA_DIR=${CORFU_DATA_DIR:-/data/corfu-raft}

# Set names and node sets. Drivers override them by exporting, e.g.
#   CORFU_MIRROR_SET=cloud3 CORFU_MIRROR_NODES="a b c"
# before sourcing common.sh. Node sets are space-separated strings in the environment.
CORFU_HOME_SET=${CORFU_HOME_SET:-cloud1}
CORFU_MIRROR_SET=${CORFU_MIRROR_SET:-cloud2}
CORFU_MOVE_SET=${CORFU_MOVE_SET:-cloud3}
# shellcheck disable=SC2206
CORFU_HOME_NODES=(${CORFU_HOME_NODES:-${CORFU_HOME_NODES_DEFAULT[*]}})
# shellcheck disable=SC2206
CORFU_MIRROR_NODES=(${CORFU_MIRROR_NODES:-${CORFU_MIRROR_NODES_DEFAULT[*]}})
# CORFU_MOVE_NODES="" (empty, but set) means "no move target" (steady-state Fig 10).
if [ -n "${CORFU_MOVE_NODES+x}" ]; then
  # shellcheck disable=SC2206
  CORFU_MOVE_NODES=(${CORFU_MOVE_NODES})
else
  CORFU_MOVE_NODES=("${CORFU_MOVE_NODES_DEFAULT[@]}")
fi
readarray -t ALL_CORFU_NODES < <(uniq_nodes "${CORFU_HOME_NODES[@]}" "${CORFU_MIRROR_NODES[@]}" "${CORFU_MOVE_NODES[@]}")

# One sequencer per set, on the set's first node. Only home's is active.
CORFU_HOME_SEQ_NODE=${CORFU_HOME_NODES[0]}
CORFU_MIRROR_SEQ_NODE=${CORFU_MIRROR_NODES[0]}
CORFU_MOVE_SEQ_NODE=${CORFU_MOVE_NODES[0]:-}
readarray -t CORFU_SEQ_NODES < <(uniq_nodes "$CORFU_HOME_SEQ_NODE" "$CORFU_MIRROR_SEQ_NODE" "$CORFU_MOVE_SEQ_NODE")

# Consumers that preflight must check (drivers set CORFU_CONSUMER_NODES="a b").
# shellcheck disable=SC2206
CORFU_CONSUMER_NODES=(${CORFU_CONSUMER_NODES:-})

CORFU_JAVA_OPTS=${CORFU_JAVA_OPTS:-}

corfu_peers_spec() { # <set> <nodes...>  ->  id@host:raftPort:grpcPort,...
  local set_name=$1; shift
  local nodes=("$@") spec="" i
  for i in "${!nodes[@]}"; do
    spec+="${spec:+,}${set_name}-${i}@${nodes[$i]}:${CORFU_RAFT_PORT}:${CORFU_GRPC_PORT}"
  done
  echo "$spec"
}

# CorfuCli runs on the control host from the deployed jar.
corfu_cli() {
  # shellcheck disable=SC2086
  (cd "$SKYLOG_HOME" && java $CORFU_JAVA_OPTS -cp "$SKYLOG_HOME/$ALL_JAR" org.dassl.skylog.corfu.admin.CorfuCli "$@")
}

start_corfu_sequencers() {
  local node
  log "Starting Corfu sequencers on ${CORFU_SEQ_NODES[*]}"
  for node in "${CORFU_SEQ_NODES[@]}"; do
    rsh "$node" "$_JENV nohup java $CORFU_JAVA_OPTS -cp $ALL_JAR org.dassl.skylog.corfu.sequencer.SequencerServer --port $CORFU_SEQ_PORT > corfu_sequencer.log 2>&1 < /dev/null & echo \$! > corfu_sequencer.pid"
  done
  for node in "${CORFU_SEQ_NODES[@]}"; do
    wait_for_port "$node" "$CORFU_SEQ_PORT" 60 || die "sequencer on $node did not start"
  done
}

corfu_seq_node_for() { # <set> <fallback>
  case "$1" in
    "$CORFU_HOME_SET")   echo "${CORFU_HOME_SEQ_NODE:-$2}" ;;
    "$CORFU_MIRROR_SET") echo "${CORFU_MIRROR_SEQ_NODE:-$2}" ;;
    "$CORFU_MOVE_SET")   echo "${CORFU_MOVE_SEQ_NODE:-$2}" ;;
    *)                   echo "$2" ;;
  esac
}

# Starts a set's servers. Safe before the layout exists: each waits for a layout naming its set.
start_corfu_set() { # <stream> <set> <zk> <nodes...>
  local stream=$1 set_name=$2 zk=$3; shift 3
  local nodes=("$@") peers_spec seq_endpoint i
  peers_spec=$(corfu_peers_spec "$set_name" "${nodes[@]}")
  seq_endpoint="$(corfu_seq_node_for "$set_name" "${nodes[0]}"):${CORFU_SEQ_PORT}"
  log "Starting Corfu set $set_name on ${nodes[*]} (engine ${CORFU_ENGINE:-raft})"
  for i in "${!nodes[@]}"; do
    rsh "${nodes[$i]}" "cd $SKYLOG_HOME && CORFU_JAVA_OPTS='$CORFU_JAVA_OPTS' CORFU_DATA_DIR='$CORFU_DATA_DIR' CORFU_ENGINE='${CORFU_ENGINE:-raft}' bash scripts/start_corfu.sh $stream $set_name ${set_name}-${i} $zk $peers_spec $seq_endpoint" &
  done
  wait
  verify_engine_started "$set_name" "${nodes[@]}"
}

# A server that silently came up on the wrong engine would produce plausible wrong numbers.
verify_engine_started() { # <set> <nodes...>
  local set_name=$1; shift
  local want="${CORFU_ENGINE:-raft}" got i nodes=("$@")
  for i in "${!nodes[@]}"; do
    got=$(rsh "${nodes[$i]}" "grep -oP '(?<=^corfu.engine=).*' $SKYLOG_HOME/corfu-${set_name}-${set_name}-${i}.properties 2>/dev/null" | tr -d '[:space:]')
    [ "$got" = "$want" ] || die "${nodes[$i]} started set $set_name on engine '${got:-<none>}', expected '$want'"
  done
  log "set $set_name confirmed on engine $want"
}

start_corfu_cluster() { # <stream> <zk>
  start_corfu_set "$1" "$CORFU_HOME_SET" "$2" "${CORFU_HOME_NODES[@]}"
  start_corfu_set "$1" "$CORFU_MIRROR_SET" "$2" "${CORFU_MIRROR_NODES[@]}"
  if [ ${#CORFU_MOVE_NODES[@]} -gt 0 ] && [ "$CORFU_MOVE_SET" != "$CORFU_MIRROR_SET" ]; then
    # Started now, admitted later (keeps JVM start-up out of the measured window).
    start_corfu_set "$1" "$CORFU_MOVE_SET" "$2" "${CORFU_MOVE_NODES[@]}"
  fi
}

stop_corfu_cluster() {
  local node
  log "Stopping Corfu cluster"
  for node in $(uniq_nodes "${ALL_CORFU_NODES[@]}" "${CORFU_SEQ_NODES[@]}"); do
    rsh "$node" "cd $SKYLOG_HOME 2>/dev/null && CORFU_DATA_DIR='$CORFU_DATA_DIR' bash scripts/stop_corfu.sh" >/dev/null 2>&1 &
  done
  wait
}

create_corfu_stream() { # <stream> <zk> [with_mirror=true]
  local stream=$1 zk=$2 with_mirror=${3:-true}
  local args=(create -s "$stream" -z "$zk" --engine "${CORFU_ENGINE:-raft}" --set "$CORFU_HOME_SET"
    --sequencer "${CORFU_HOME_SEQ_NODE}:${CORFU_SEQ_PORT}"
    --peers "$(corfu_peers_spec "$CORFU_HOME_SET" "${CORFU_HOME_NODES[@]}")")
  if [ "$with_mirror" = "true" ]; then
    args+=(--mirror-set "$CORFU_MIRROR_SET" --mirror-sequencer "${CORFU_MIRROR_SEQ_NODE}:${CORFU_SEQ_PORT}"
      --mirror-peers "$(corfu_peers_spec "$CORFU_MIRROR_SET" "${CORFU_MIRROR_NODES[@]}")")
  fi
  log "Creating Corfu stream $stream (mirror=$with_mirror)"
  corfu_cli "${args[@]}"
}

# corfu_move_mirror <stream> <zk> <report csv>
corfu_move_mirror() {
  local stream=$1 zk=$2 report=${3:-$SKYLOG_HOME/corfu_reconfig.csv}
  log "Corfu move-mirror: $CORFU_MIRROR_SET -> $CORFU_MOVE_SET"
  corfu_cli move-mirror -s "$stream" -z "$zk" --set "$CORFU_MOVE_SET" \
    --sequencer "${CORFU_MOVE_SEQ_NODE}:${CORFU_SEQ_PORT}" \
    --peers "$(corfu_peers_spec "$CORFU_MOVE_SET" "${CORFU_MOVE_NODES[@]}")" \
    --report "$report"
}

corfu_status() { corfu_cli status -s "$1" -z "$2"; }

# Control-plane ZK + sequencers (no Kafka, no AdminServer).
start_corfu_infra() {
  stop_corfu_cluster
  stop_admin_zk
  start_admin_zk
  start_corfu_sequencers
}

# Fails up front if any node lacks java, the launcher script, or a jar with Corfu in it.
corfu_preflight() {
  local nodes failed=() node
  readarray -t nodes < <(uniq_nodes "${ALL_CORFU_NODES[@]}" "${PRODUCER_NODES[@]}" "${ADMIN_ZK_NODES[@]}" "${CORFU_CONSUMER_NODES[@]}" "$CONTROL_NODE")
  log "Corfu preflight over ${#nodes[@]} nodes"
  for node in "${nodes[@]}"; do
    rsh "$node" "command -v java >/dev/null && test -f $SKYLOG_HOME/scripts/start_corfu.sh \
      && java -cp $SKYLOG_HOME/$ALL_JAR org.dassl.skylog.corfu.admin.CorfuCli --help >/dev/null 2>&1" \
      2>/dev/null || failed+=("$node")
  done
  [ ${#failed[@]} -eq 0 ] || die "Corfu preflight failed on: ${failed[*]} (run artifact/setup/all.sh)"
  log "Corfu preflight OK"
}

# Remounts /data with ext4 barriers off on Corfu storage nodes (the paper's Corfu
# configuration). CORFU_MOUNT_OPTS="barrier,commit=5" restores the stock setting; CORFU_SKIP_MOUNT_TUNING=1 skips.
prepare_storage_mounts() {
  local nodes=("$@") node
  [ ${#nodes[@]} -eq 0 ] && nodes=("${ALL_CORFU_NODES[@]}")
  if [ -n "${CORFU_SKIP_MOUNT_TUNING:-}" ]; then log "Skipping /data mount tuning"; return 0; fi
  local opts=${CORFU_MOUNT_OPTS:-nobarrier,commit=60}
  log "Remounting /data ($opts) on ${nodes[*]}"
  for node in "${nodes[@]}"; do
    rsh "$node" "sudo mount -o remount,$opts /data" &
  done
  wait
}

corfu_topology() {
  log "Corfu topology"
  echo "      home   ($CORFU_HOME_SET):   ${CORFU_HOME_NODES[*]}"
  echo "      mirror ($CORFU_MIRROR_SET): ${CORFU_MIRROR_NODES[*]}"
  echo "      move target ($CORFU_MOVE_SET): ${CORFU_MOVE_NODES[*]:-<none>}"
  echo "      sequencers:  ${CORFU_SEQ_NODES[*]} (active: $CORFU_HOME_SEQ_NODE)"
  echo "      producer:    ${PRODUCER_NODES[*]}   echo server: $ECHO_NODE"
  echo "      consumers:   ${CORFU_CONSUMER_NODES[*]:-<none>}"
  echo "      layout zk:   ${ADMIN_ZK_NODES[*]}"
}
