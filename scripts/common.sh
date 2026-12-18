#!/bin/bash
# shellcheck disable=SC2029  # remote commands are intentionally expanded on the control host
# =====================================================================================
# SkyLog runtime library. Sourced (never executed) by:
#   - the experiment drivers in artifact/experiments/ (on the control host),
#   - the node-side scripts in this directory (start_kafka.sh, ...), which run on each node
#     from the deployed copy in $SKYLOG_HOME/scripts,
#   - scripts/start_order_replicator.sh, which the AdminServer runs on the control host.
#
# All IPs and roles come from cluster.env (artifact/config/cluster.env). Nothing in this
# file names a node.
#
# Conventions:
#   * Every remote java process is launched with `cd $SKYLOG_HOME` and
#     SKYLOG_CONF_DIR=$SKYLOG_HOME/conf, the generated configuration (the jar has none).
#   * Every background process writes <name>.pid next to its <name>.log in $SKYLOG_HOME.
#   * Functions that talk to many nodes do it in parallel and wait.
# =====================================================================================

_COMMON_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# --- Locate cluster.env --------------------------------------------------------------
if [ -n "${SKYLOG_CLUSTER_ENV:-}" ]; then
  _CLUSTER_ENV=$SKYLOG_CLUSTER_ENV
elif [ -f "$_COMMON_DIR/../artifact/config/cluster.env" ]; then
  _CLUSTER_ENV="$_COMMON_DIR/../artifact/config/cluster.env"   # repo checkout (control host)
elif [ -f "$_COMMON_DIR/../conf/cluster.env" ]; then
  _CLUSTER_ENV="$_COMMON_DIR/../conf/cluster.env"              # deployed copy on a node
else
  echo "scripts/common.sh: cannot find cluster.env (set SKYLOG_CLUSTER_ENV)" >&2
  return 1 2>/dev/null || exit 1
fi
# shellcheck source=../artifact/config/cluster.env
source "$_CLUSTER_ENV"

REPO_ROOT=$(cd "$_COMMON_DIR/.." && pwd)   # repo on the control host, $SKYLOG_HOME on a node
RESULTS_ROOT=${RESULTS_ROOT:-$REPO_ROOT/artifact/results}
export SKYLOG_CONF_DIR=${SKYLOG_CONF_DIR:-$SKYLOG_HOME/conf}

ALL_JAR=target/skylog-1.0-all.jar
ADMIN_JAR=target/skylog-1.0-admin.jar

# Clouds whose Kafka clusters an experiment starts. Drivers override this.
ACTIVE_CLOUDS=${ACTIVE_CLOUDS:-"cloud1 cloud2 cloud3"}
# Nodes running a producer (+ the echo server, which must share the producer's clock).
# shellcheck disable=SC2206
PRODUCER_NODES=(${PRODUCER_NODES:-$PRODUCER_HOME})
ECHO_NODE=${ECHO_NODE:-${PRODUCER_NODES[0]}}

SSH_OPTS=(-o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=15 -o ServerAliveInterval=30 -o LogLevel=ERROR)

# rsh <node> <command...>: run a command on a node as $SSH_USER.
rsh() {
  local node=$1; shift
  ssh "${SSH_OPTS[@]}" "$SSH_USER@$node" "$@"
}

# Prefix for every remote java launch.
_JENV="cd $SKYLOG_HOME || exit 1; export SKYLOG_CONF_DIR=$SKYLOG_HOME/conf;"

log() { echo ">>> [$(date -u +%H:%M:%S)] $*"; }
warn() { echo "!!! [$(date -u +%H:%M:%S)] $*" >&2; }
die() { warn "$*"; exit 1; }

uniq_nodes() { printf '%s\n' "$@" | awk 'NF && !seen[$0]++'; }

# --- Events (control-host wall clock, ms) --------------------------------------------
# EVENTS_CSV is set by the experiment driver; without it events go to stdout only.
event() {
  local name=$1 note=${2:-}
  local ts
  ts=$(date +%s%3N)
  echo ">>> EVENT $name @ $ts ${note}"
  if [ -n "${EVENTS_CSV:-}" ]; then
    [ -f "$EVENTS_CSV" ] || echo "event,epoch_ms,note" > "$EVENTS_CSV"
    echo "$name,$ts,${note//,/;}" >> "$EVENTS_CSV"
  fi
}

# --- Per-cloud helpers -----------------------------------------------------------------
cloud_num() { echo "${1#cloud}"; }
cloud_nodes() { local -n _cn="CLOUD$(cloud_num "$1")_NODES"; echo "${_cn[@]}"; }
cloud_port() { local v; v="CLOUD$(cloud_num "$1")_PORT"; echo "${!v}"; }
cloud_id_base() { local v; v="CLOUD$(cloud_num "$1")_BROKER_ID_BASE"; echo "${!v}"; }
cloud_consumer() { local v; v="CLOUD$(cloud_num "$1")_CONSUMER"; echo "${!v}"; }
cloud_zk() { local v; v="CLOUD$(cloud_num "$1")_ZK"; echo "${!v}"; }   # nearest control-plane ZK
cloud_zk_connect() { # the cloud's own (broker-colocated) ZooKeeper ensemble
  local out="" n
  for n in $(cloud_nodes "$1"); do out+="${out:+,}$n:2181"; done
  echo "$out"
}
cloud_bootstrap() {
  local out="" n p
  p=$(cloud_port "$1")
  for n in $(cloud_nodes "$1"); do out+="${out:+,}$n:$p"; done
  echo "$out"
}
all_broker_nodes() { uniq_nodes "${CLOUD1_NODES[@]}" "${CLOUD2_NODES[@]}" "${CLOUD3_NODES[@]}"; }
admin_zk_connect() {
  local out="" n
  for n in "${ADMIN_ZK_NODES[@]}"; do out+="${out:+,}$n:2181"; done
  echo "$out"
}

# --- Port waiting ----------------------------------------------------------------------
# wait_for_port <host> <port> [timeout_s]: returns 1 on timeout (default 120 s).
wait_for_port() {
  local node=$1 port=$2 timeout=${3:-120} waited=0
  until timeout 3 bash -c "</dev/tcp/$node/$port" 2>/dev/null; do
    if [ "$waited" -ge "$timeout" ]; then
      warn "$node:$port not reachable after ${timeout}s"
      return 1
    fi
    sleep 2; waited=$((waited + 2))
  done
}
# wait_for_listen <node> <port> [timeout s]: like wait_for_port but checks the listening
# socket on the node itself, without connecting. Needed for E2ELatencyServer, which writes its
# percentile files once, on the first client disconnect: a probe connection would trigger
# that with no samples and the real files would never be written.
wait_for_listen() {
  local node=$1 port=$2 timeout=${3:-120} waited=0
  until rsh "$node" "ss -lntH 2>/dev/null | grep ':$port ' >/dev/null"; do
    if [ "$waited" -ge "$timeout" ]; then
      warn "$node:$port not listening after ${timeout}s"
      return 1
    fi
    sleep 2; waited=$((waited + 2))
  done
}

# --- Per-cloud ZooKeeper + Kafka ------------------------------------------------------
start_zk_cluster() { # <cloud>
  local cloud=$1 servers="" i n
  local nodes
  read -r -a nodes <<< "$(cloud_nodes "$cloud")"
  for n in "${nodes[@]}"; do servers+="${servers:+,}$n"; done
  log "Starting ZooKeeper for $cloud on ${nodes[*]}"
  for i in "${!nodes[@]}"; do
    rsh "${nodes[$i]}" "bash $SKYLOG_HOME/scripts/start_zk_cluster.sh $cloud $i $servers" &
  done
  wait
}

start_kafka_cluster() { # <cloud>
  local cloud=$1 port base zk i
  local nodes
  read -r -a nodes <<< "$(cloud_nodes "$cloud")"
  port=$(cloud_port "$cloud"); base=$(cloud_id_base "$cloud"); zk=$(cloud_zk_connect "$cloud")
  log "Starting Kafka $cloud on ${nodes[*]} (port $port, broker ids from $base)"
  for i in "${!nodes[@]}"; do
    rsh "${nodes[$i]}" "bash $SKYLOG_HOME/scripts/start_kafka.sh ${nodes[$i]} $((base + i)) $port $zk ${KAFKA_TUNED:-false}" &
  done
  wait
}

start_kafka_clusters() {
  local c
  for c in $ACTIVE_CLOUDS; do start_zk_cluster "$c"; done
  sleep 5
  for c in $ACTIVE_CLOUDS; do start_kafka_cluster "$c"; done
  wait_for_kafka
}

wait_for_kafka() {
  local c n
  for c in $ACTIVE_CLOUDS; do
    for n in $(cloud_nodes "$c"); do
      wait_for_port "$n" "$(cloud_port "$c")" 180 || die "Kafka $c broker $n did not come up (see $LOG_DIR/kafka.log on it)"
    done
  done
  log "Kafka up: $ACTIVE_CLOUDS"
}

# stop_kafka_on <nodes...>: stops broker + colocated ZK and wipes their data (stop_kafka.sh).
stop_kafka_on() {
  local n
  for n in "$@"; do rsh "$n" "bash $SKYLOG_HOME/scripts/stop_kafka.sh" >/dev/null 2>&1 & done
  wait
}
stop_kafka_cloud() { # <cloud> -- the Fig 12 "cloud outage"
  local nodes
  read -r -a nodes <<< "$(cloud_nodes "$1")"
  log "Stopping Kafka+ZK on $1 (${nodes[*]})"
  stop_kafka_on "${nodes[@]}"
}
stop_kafka_all() {
  log "Stopping Kafka+ZK on all brokers"
  local nodes
  readarray -t nodes < <(all_broker_nodes)
  stop_kafka_on "${nodes[@]}"
}

# --- Control-plane ZooKeeper (one per site) ------------------------------------------
ADMIN_ZK_DATA_DIR=/data/zookeeper-admin
start_admin_zk() {
  log "Starting control-plane ZooKeeper on ${ADMIN_ZK_NODES[*]}"
  local servers="" i n
  for i in "${!ADMIN_ZK_NODES[@]}"; do
    servers+="server.$i=${ADMIN_ZK_NODES[$i]}:2888:3888\\n"
  done
  for i in "${!ADMIN_ZK_NODES[@]}"; do
    rsh "${ADMIN_ZK_NODES[$i]}" "set -e; rm -rf $ADMIN_ZK_DATA_DIR; mkdir -p $ADMIN_ZK_DATA_DIR $LOG_DIR $SKYLOG_HOME; echo $i > $ADMIN_ZK_DATA_DIR/myid
      printf 'dataDir=$ADMIN_ZK_DATA_DIR\\nclientPort=2181\\nmaxClientCnxns=0\\nadmin.enableServer=false\\ntickTime=2000\\ninitLimit=10\\nsyncLimit=5\\n4lw.commands.whitelist=*\\n$servers' > $SKYLOG_HOME/zk-admin.properties
      nohup $KAFKA_HOME/bin/zookeeper-server-start.sh $SKYLOG_HOME/zk-admin.properties > $LOG_DIR/zk-admin.log 2>&1 < /dev/null &" &
  done
  wait
  for n in "${ADMIN_ZK_NODES[@]}"; do
    wait_for_port "$n" 2181 60 || die "control-plane ZooKeeper on $n did not start ($LOG_DIR/zk-admin.log)"
  done
}
stop_admin_zk() {
  log "Stopping control-plane ZooKeeper"
  local n
  for n in "${ADMIN_ZK_NODES[@]}"; do
    rsh "$n" "pkill -f '[z]k-admin.properties'; sleep 2; pkill -9 -f '[z]k-admin.properties'; rm -rf $ADMIN_ZK_DATA_DIR $LOG_DIR/zk-admin.log; true" >/dev/null 2>&1 &
  done
  wait
}

# --- AdminServer ------------------------------------------------------------------------
# Runs on the control host: it shells out to scripts/start_order_replicator.sh, which
# ssh-es to the replicator node, and only the control host holds the ssh keys.
ADMIN_URL="http://$ADMIN_NODE:$ADMIN_PORT"
# start_admin_server [log name] [extra JVM opts]
start_admin_server() {
  local logname=${1:-admin_server.log} jopts=${2:-} i
  log "Starting AdminServer on $ADMIN_NODE:$ADMIN_PORT (log $logname)"
  rsh "$ADMIN_NODE" "$_JENV nohup java -Dskylog.diskless=false -Dskylog.conf.dir=$SKYLOG_HOME/conf $jopts -jar $ADMIN_JAR --server.port=$ADMIN_PORT > $logname 2>&1 < /dev/null & echo \$! > admin_server.pid"
  # A restarted admin resumes an interrupted reconfiguration before binding the port.
  for i in $(seq "${ADMIN_START_TIMEOUT:-180}"); do
    if rsh "$ADMIN_NODE" "ss -lntH 2>/dev/null | grep -q ':$ADMIN_PORT '"; then
      log "AdminServer listening (after ${i}s)"
      return 0
    fi
    if ! rsh "$ADMIN_NODE" "kill -0 \$(cat $SKYLOG_HOME/admin_server.pid) 2>/dev/null"; then
      break
    fi
    sleep 1
  done
  warn "AdminServer failed to start; last lines of $logname:"
  rsh "$ADMIN_NODE" "tail -30 $SKYLOG_HOME/$logname" >&2 || true
  return 1
}

# Waits for the admin port to actually be released (a JVM keeps listening during shutdown;
# a racing restart would otherwise die with "port in use" while the old one keeps serving).
stop_admin_server() {
  log "Stopping AdminServer"
  rsh "$ADMIN_NODE" "
    pkill -f '[s]kylog-1.0-admin.jar' 2>/dev/null
    for _ in \$(seq 30); do ss -lntH 2>/dev/null | grep -q ':$ADMIN_PORT ' || exit 0; sleep 1; done
    pkill -9 -f '[s]kylog-1.0-admin.jar' 2>/dev/null
    for _ in \$(seq 10); do ss -lntH 2>/dev/null | grep -q ':$ADMIN_PORT ' || exit 0; sleep 1; done
    echo 'port $ADMIN_PORT still held' >&2; exit 1" || return 1
  rsh "$ADMIN_NODE" "rm -f $SKYLOG_HOME/admin_server.pid" || true
}
admin_alive() { timeout 3 bash -c "</dev/tcp/$ADMIN_NODE/$ADMIN_PORT" 2>/dev/null; }

# admin_post <path> <json>: POST to the AdminServer; fails on non-2xx.
admin_post() {
  local path=$1 body=$2 out code
  out=$(curl -sS -m "${ADMIN_TIMEOUT:-300}" -o - -w '\n%{http_code}' -X POST "$ADMIN_URL$path" \
          -H 'Content-Type: application/json' -d "$body") || { warn "POST $path failed (curl)"; return 1; }
  code=${out##*$'\n'}
  echo "    POST $path $body -> HTTP $code ${out%$'\n'*}"
  case "$code" in 2*) ;; *) warn "POST $path returned HTTP $code"; return 1 ;; esac
  # The admin reports some failures as HTTP 200 with {"success":false}.
  if [[ "$out" == *'"success":false'* ]]; then warn "POST $path returned success=false"; return 1; fi
  return 0
}

create_topic_with_admin() { # <topic> [cloud] [shards] [replication]
  local topic=$1 cloud=${2:-cloud1} shards=${3:-1} rf=${4:-3}
  log "Create stream $topic on $cloud (shards=$shards rf=$rf)"
  admin_post /admin/streams "{\"cloud\":\"$cloud\",\"streamId\":\"$topic\",\"shards\":$shards,\"replications\":$rf}"
}

# dup_topic <topic> <src> <dst> [startReplicator=true] [orderBatchSize] [fail=false]
dup_topic() {
  local topic=$1 src=$2 dst=$3 start=${4:-true} batch=${5:-} fail=${6:-false}
  local extra=""
  [ -n "$batch" ] && extra+=",\"orderBatchSize\":$batch"
  [ "$fail" = "true" ] && extra+=",\"fail\":true"
  log "Dup $topic $src -> $dst (startReplicator=$start${batch:+ orderBatchSize=$batch} fail=$fail)"
  admin_post /admin/streams/dup "{\"srcCloud\":\"$src\",\"dstCloud\":\"$dst\",\"streamId\":\"$topic\",\"shardId\":0,\"startReplicator\":$start$extra}"
}
collapse_topic() { # <topic> <src (removed)> <dst (kept)>
  log "Collapse $1 $2 -> $3"
  admin_post /admin/streams/collapse "{\"srcCloud\":\"$2\",\"dstCloud\":\"$3\",\"streamId\":\"$1\",\"shardId\":0}"
}
move_topic() {
  log "Move $1 $2 -> $3"
  admin_post /admin/streams/move "{\"srcCloud\":\"$2\",\"dstCloud\":\"$3\",\"streamId\":\"$1\",\"shardId\":0}"
}
seal_topic() { log "Seal $1"; admin_post /admin/streams/seal "{\"streamId\":\"$1\",\"shardId\":0}"; }
unseal_topic() { log "Unseal $1"; admin_post /admin/streams/unseal "{\"streamId\":\"$1\",\"shardId\":0}"; }
recover_topic() { # <topic> <failed cloud>
  log "Recover $1 from failed $2"
  admin_post /admin/streams/recover "{\"failCloud\":\"$2\",\"streamId\":\"$1\",\"shardId\":0}"
}

# --- Replicators ----------------------------------------------------------------------
# start_order_replicator <src> <dst> <topic> <offset> [batch] [node]
# Same script the AdminServer calls; runs locally on the control host and ssh-es out.
start_order_replicator() {
  local src=$1 dst=$2 topic=$3 offset=$4 batch=${5:-} node=${6:-$REPLICATOR_NODE}
  log "Start OrderReplicator $src -> $dst for $topic from offset $offset on $node${batch:+ (batch $batch)}"
  bash "$_COMMON_DIR/start_order_replicator.sh" "$node" "$src" "$dst" "$topic" "${topic}-order" "$offset" "$batch"
}
# stop_order_replicator <topic> [node] [signal]
stop_order_replicator() {
  local topic=$1 node=${2:-$REPLICATOR_NODE} sig=${3:-TERM}
  log "Stop OrderReplicator for $topic on $node (SIG$sig)"
  rsh "$node" "cd $SKYLOG_HOME; f=order_replicator_${topic}.pid
    if [ -f \$f ] && kill -0 \$(cat \$f) 2>/dev/null; then kill -$sig \$(cat \$f); fi
    for _ in \$(seq 20); do pgrep -f '[O]rderReplicator.* -st $topic ' >/dev/null || break; sleep 0.5; done
    pkill -9 -f '[O]rderReplicator.* -st $topic ' 2>/dev/null; rm -f \$f; true"
}
# get_replicator_checkpoint [node]
get_replicator_checkpoint() {
  local node=${1:-$REPLICATOR_NODE}
  rsh "$node" "cat $SKYLOG_HOME/order_replicator_checkpoint.txt 2>/dev/null || true" | tr -d '\r\n '
}

# start_data_replicator <topic> [src] [dst] [min_batch] [max_batch] [node]
start_data_replicator() {
  local topic=$1 src=${2:-cloud1} dst=${3:-cloud2} minb=${4:-} maxb=${5:-} node=${6:-$REPLICATOR_NODE}
  local extra=""
  [ -n "$minb" ] && extra+=" --min-batch=$minb"
  [ -n "$maxb" ] && extra+=" --max-batch=$maxb"
  log "Start DataReplicator $src -> $dst for $topic on $node${extra}"
  rsh "$node" "$_JENV nohup java -cp $ALL_JAR org.dassl.skylog.replicator.DataReplicator $src $dst $topic $topic 0 0$extra > data_replicator_$topic.log 2>&1 < /dev/null & echo \$! > data_replicator_$topic.pid"
}
stop_data_replicator() { # <topic> [node]
  local topic=$1 node=${2:-$REPLICATOR_NODE}
  stop_process_on_node "$node" "$SKYLOG_HOME/data_replicator_$topic.pid"
}

# --- Generic process control -----------------------------------------------------------
# stop_process_on_node <node> <pidfile> [signal]: signal, wait up to 10 s, then KILL.
stop_process_on_node() {
  local node=$1 pid_file=$2 sig=${3:-TERM}
  rsh "$node" "[ -f $pid_file ] || exit 0; p=\$(cat $pid_file)
    if kill -0 \$p 2>/dev/null; then kill -$sig \$p
      for _ in \$(seq 20); do kill -0 \$p 2>/dev/null || break; sleep 0.5; done
      kill -9 \$p 2>/dev/null; fi
    rm -f $pid_file; true" 2>/dev/null || true
}

# --- Producers ---------------------------------------------------------------------------
# start_producer <node> <threads> <topic> <runtime> <mode> <e2e> <max_records> <size> <zk>
#                [rate] [inflight] [warmup_s]
# Outputs sky_producer_<node>_<size>{,_percentiles,_timeseries}.csv and sky_producer_<node>.log
start_producer() {
  local node=$1 t=$2 topic=$3 runtime=$4 mode=$5 e2e=$6 maxr=$7 size=$8 zk=$9
  local rate=${10:-} inflight=${11:-1} warmup=${12:-0}
  local flags=""
  [ "$e2e" = "true" ] && flags+=" --timestamp"
  [ -n "$rate" ] && flags+=" --rate $rate"
  [ "$inflight" -gt 1 ] && flags+=" --inflight $inflight"
  [ "$warmup" -gt 0 ] && flags+=" --warmup $warmup"
  log "Producer on $node: $t threads, topic $topic, mode $mode, runtime ${runtime}s${flags}"
  rsh "$node" "$_JENV nohup java ${CORFU_JAVA_OPTS:-} -cp $ALL_JAR org.dassl.skylog.demo.SkyLogProducer \
      --topic $topic --output sky_producer_${node}_${size}.csv --runtime $runtime --threads $t \
      --size $size --mode $mode --max-records $maxr --zookeeper $zk $flags \
      > sky_producer_${node}.log 2>&1 < /dev/null & echo \$! > producer_${node}.pid"
}

# run_sync_producer <threads> <topic> <runtime> <mode> <e2e> <max_records> <size> <zk> [rate] [inflight]
# Spreads threads over PRODUCER_NODES (a single node in every paper experiment).
run_sync_producer() {
  local threads=$1 n=${#PRODUCER_NODES[@]} idx t
  for idx in "${!PRODUCER_NODES[@]}"; do
    t=$((threads / n)); [ "$idx" -lt $((threads % n)) ] && t=$((t + 1))
    if [ "$t" -gt 0 ]; then
      start_producer "${PRODUCER_NODES[$idx]}" "$t" "$2" "$3" "$4" "$5" "$6" "$7" "$8" "${9:-}" "${10:-1}" "${CORFU_WARMUP_SEC:-0}"
    fi
  done
}

# SIGUSR2 = graceful stop (producer writes its CSVs), then make sure it is gone.
stop_producers() {
  local node
  log "Stopping producers on ${PRODUCER_NODES[*]}"
  for node in "${PRODUCER_NODES[@]}"; do
    rsh "$node" "f=$SKYLOG_HOME/producer_${node}.pid; [ -f \$f ] && kill -USR2 \$(cat \$f) 2>/dev/null; true" || true
  done
  sleep 5
  for node in "${PRODUCER_NODES[@]}"; do
    rsh "$node" "f=$SKYLOG_HOME/producer_${node}.pid; [ -f \$f ] || exit 0; p=\$(cat \$f)
      for _ in \$(seq 30); do kill -0 \$p 2>/dev/null || break; sleep 1; done
      kill \$p 2>/dev/null; rm -f \$f; true" || true
  done
  sweep_stray_producers
}

# SIGUSR1 = suspend one appender's heartbeat (the Fig 9 "client failure").
partial_stop_producers() {
  local node
  for node in "${PRODUCER_NODES[@]}"; do
    log "SIGUSR1 (partial client failure) to producer on $node"
    rsh "$node" "f=$SKYLOG_HOME/producer_${node}.pid; [ -f \$f ] && kill -USR1 \$(cat \$f); true" || true
  done
}

sweep_stray_producers() {
  local node
  for node in "${PRODUCER_NODES[@]}"; do
    rsh "$node" "pkill -f '[o]rg.dassl.skylog.demo.SkyLogProducer'; sleep 1; pkill -9 -f '[o]rg.dassl.skylog.demo.SkyLogProducer'; true" >/dev/null 2>&1 || true
  done
}

# --- Consumers ---------------------------------------------------------------------------
# start_skylog_consumer <cloud> <run_id> <node> <topic> <runtime> <mode> <e2e> <zk> <max_records>
#                       [offset=0] [extra args]
# Writes <cloud>_sky_consumer_<run_id>.{log,pid} and <cloud>_skylog_perf_<run_id>.csv.
start_skylog_consumer() {
  local cloud=$1 run_id=$2 node=$3 topic=$4 runtime=$5 mode=$6 e2e=$7 zk=$8 maxr=$9
  local ckpt=${10:-0} extra=${11:-}
  local lat=""
  [ "$e2e" = "true" ] && lat="--latency --echo-server $ECHO_NODE --echo-port1 9090 --echo-port2 9091"
  log "Consumer $cloud#$run_id on $node (offset $ckpt, runtime ${runtime}s) $extra"
  rsh "$node" "$_JENV nohup java ${CORFU_JAVA_OPTS:-} ${CONSUMER_JAVA_OPTS:-} -cp $ALL_JAR org.dassl.skylog.demo.SkyLogConsumer \
      --stream $topic --shard 0 --cloud $cloud --output ${cloud}_skylog_perf_${run_id}.csv \
      --runtime $runtime --interval 1 --offset $ckpt --mode $mode $lat --zookeeper $zk \
      --max-records $maxr $extra > ${cloud}_sky_consumer_${run_id}.log 2>&1 < /dev/null & \
      echo \$! > ${cloud}_sky_consumer_${run_id}.pid"
}

# SIGUSR2 = graceful stop; the consumer writes checkpoint.txt with its last offset.
stop_skylog_consumer() { # <cloud> <run_id> <node>
  local cloud=$1 run_id=$2 node=$3
  log "SIGUSR2 to consumer $cloud#$run_id on $node"
  rsh "$node" "f=$SKYLOG_HOME/${cloud}_sky_consumer_${run_id}.pid; [ -f \$f ] || exit 0; p=\$(cat \$f)
    kill -USR2 \$p 2>/dev/null
    for _ in \$(seq 20); do kill -0 \$p 2>/dev/null || break; sleep 0.5; done; true" || true
}

get_consumer_checkpoint() { # <node>
  rsh "$1" "cat $SKYLOG_HOME/checkpoint.txt 2>/dev/null || true" | tr -d '\r\n '
}

# wait_for_consumers_completion <max_wait_s> <cloud:node:run_id>...
# Waits until each consumer log has [FINAL]; 0 = no cap. Returns 1 on timeout.
wait_for_consumers_completion() {
  local max_wait=$1; shift
  local waited=0 spec cloud node rid pending
  while true; do
    pending=()
    for spec in "$@"; do
      IFS=: read -r cloud node rid <<< "$spec"
      rsh "$node" "grep -q '\\[FINAL\\]' $SKYLOG_HOME/${cloud}_sky_consumer_${rid}.log" 2>/dev/null || pending+=("$spec")
    done
    if [ ${#pending[@]} -eq 0 ]; then log "Consumers finished: $*"; return 0; fi
    if [ "$max_wait" -gt 0 ] && [ "$waited" -ge "$max_wait" ]; then
      warn "Consumers not finished after ${max_wait}s: ${pending[*]}"
      return 1
    fi
    sleep 5; waited=$((waited + 5))
  done
}

sweep_stray_consumers() { # <nodes...>
  local n
  for n in "$@"; do
    rsh "$n" "pkill -f '[o]rg.dassl.skylog.demo.SkyLogConsumer'; sleep 1; pkill -9 -f '[o]rg.dassl.skylog.demo.SkyLogConsumer'; true" >/dev/null 2>&1 &
  done
  wait
}

# --- E2E echo server (on the producer node: t1 and t4 must come from one clock) ------------
start_echo_server() {
  log "Starting E2E latency server on $ECHO_NODE"
  rsh "$ECHO_NODE" "pkill -f '[E]2ELatencyServer'; cd $SKYLOG_HOME && rm -f latency_results_*.csv e2elatency_distribution_*.csv; true"
  rsh "$ECHO_NODE" "$_JENV CORFU_E2E_WARMUP_MS=$(( ${CORFU_WARMUP_SEC:-0} * 1000 )) nohup java -cp $ALL_JAR org.dassl.skylog.demo.E2ELatencyServer 9090 9091 > e2e_server.log 2>&1 < /dev/null & echo \$! > echo.pid"
  wait_for_listen "$ECHO_NODE" 9090 30 || die "E2E latency server did not start"
}
stop_echo_server() {
  stop_process_on_node "$ECHO_NODE" "$SKYLOG_HOME/echo.pid"
}

# --- Whole-cluster hygiene ---------------------------------------------------------------
# Kills every SkyLog/Corfu JVM on the given nodes (default: all). Patterns are bracketed so
# pkill cannot match the shell running it.
SKYLOG_JAVA_PATTERN='[o]rg.dassl.skylog|[s]kylog-1.0-admin.jar'
kill_skylog_java() {
  local nodes=("$@") n
  [ ${#nodes[@]} -eq 0 ] && nodes=("${ALL_NODES[@]}")
  for n in "${nodes[@]}"; do
    rsh "$n" "pkill -f '$SKYLOG_JAVA_PATTERN'; sleep 2; pkill -9 -f '$SKYLOG_JAVA_PATTERN'; true" >/dev/null 2>&1 &
  done
  wait
}

# Removes per-run files from $SKYLOG_HOME on the given nodes (default: all). Keeps jars/conf.
clean_run_files() {
  local nodes=("$@") n
  [ ${#nodes[@]} -eq 0 ] && nodes=("${ALL_NODES[@]}")
  log "Cleaning run files on ${#nodes[@]} nodes"
  for n in "${nodes[@]}"; do
    rsh "$n" "cd $SKYLOG_HOME 2>/dev/null || exit 0; rm -f ./*.log ./*.csv ./*.pid ./*checkpoint*.txt ./corfu-*.properties ./zk-admin.properties ./kafka-server.properties ./zookeeper-*.properties; true" &
  done
  wait
}

# Brings every service down, everywhere. Safe to call repeatedly.
cluster_reset() {
  log "Resetting cluster (SkyLog JVMs, AdminServer, Kafka, ZooKeeper)"
  stop_admin_server >/dev/null 2>&1 || true
  kill_skylog_java
  stop_admin_zk
  stop_kafka_all
}

# start_skylog_infra [admin log name]: per-cloud ZK + Kafka for $ACTIVE_CLOUDS,
# control-plane ZK, AdminServer.
start_skylog_infra() {
  cluster_reset
  start_kafka_clusters
  start_admin_zk
  start_admin_server "${1:-admin_server.log}"
}
stop_skylog_infra() {
  stop_admin_server || true
  kill_skylog_java
  stop_admin_zk
  stop_kafka_all
}

# --- Deploy conf ------------------------------------------------------------------------
# push_conf [nodes...]: copies build/conf to $SKYLOG_HOME/conf on nodes (default: all).
push_conf() {
  local nodes=("$@") n src=$REPO_ROOT/build/conf/ fail=0
  [ ${#nodes[@]} -eq 0 ] && nodes=("${ALL_NODES[@]}")
  [ -f "$src/clouds_admin.yml" ] || die "no generated conf in $src (run artifact/config/gen_conf.sh)"
  log "Pushing conf to ${#nodes[@]} nodes"
  for n in "${nodes[@]}"; do
    rsync -a --delete -e "ssh ${SSH_OPTS[*]}" "$src" "$SSH_USER@$n:$SKYLOG_HOME/conf/" &
  done
  for n in "${nodes[@]}"; do wait -n || fail=1; done
  [ $fail -eq 0 ] || die "conf push failed on some node"
}

# --- Result collection -----------------------------------------------------------------
# collect_all <dest> <nodes...>: copies *.log *.csv *checkpoint*.txt corfu-*.properties
# from $SKYLOG_HOME on each node into <dest>, flat. A file name present on two nodes with
# different content is kept as <name>__<node>.<ext>.
collect_all() {
  local dest=$1; shift
  local nodes n f base stage i rc
  local -a pids=() failed=()
  readarray -t nodes < <(uniq_nodes "$@")
  mkdir -p "$dest"
  stage=$(mktemp -d "$dest/.stage.XXXX")
  log "Collecting results from ${#nodes[@]} nodes into $dest"
  for n in "${nodes[@]}"; do
    mkdir -p "$stage/$n"
    rsync -a -e "ssh ${SSH_OPTS[*]}" --include='*.log' --include='*.csv' --include='*checkpoint*.txt' \
      --include='corfu-*.properties' --exclude='*' "$SSH_USER@$n:$SKYLOG_HOME/" "$stage/$n/" \
      2>"$stage/$n.err" &
    pids+=($!)
  done
  # rsync rc 24 (a source file vanished mid-transfer) is harmless here.
  for i in "${!nodes[@]}"; do
    rc=0; wait "${pids[$i]}" || rc=$?
    if [ $rc -ne 0 ] && [ $rc -ne 24 ]; then
      failed+=("${nodes[$i]}")
      warn "collection from ${nodes[$i]} failed: $(tail -n1 "$stage/${nodes[$i]}.err" 2>/dev/null)"
    fi
  done
  for n in "${nodes[@]}"; do
    for f in "$stage/$n"/*; do
      [ -e "$f" ] || continue
      base=$(basename "$f")
      if [ ! -e "$dest/$base" ]; then
        mv "$f" "$dest/$base"
      elif ! cmp -s "$f" "$dest/$base"; then
        mv "$f" "$dest/${base%.*}__${n}.${base##*.}"
      fi
    done
  done
  rm -rf "$stage"
  if [ ${#failed[@]} -gt 0 ]; then
    warn "result collection failed on: ${failed[*]}"
    return 1
  fi
}

# --- Corfu baseline helpers --------------------------------------------------------------
# shellcheck source=corfu.sh
source "$_COMMON_DIR/corfu.sh"
