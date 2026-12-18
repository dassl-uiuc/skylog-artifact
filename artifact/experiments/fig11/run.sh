#!/bin/bash
# Fig 11: MC-Corfu producer throughput across a move-mirror (mirror cloud2 -> cloud3),
# the comparator for Fig 9's CIEL line (the plot takes the CIEL line from
# artifact/results/fig09/fuzzy, so run fig09 first).
#
# Flow: control-plane ZK + sequencers; Corfu sets cloud1
# (home, Clem n0,n1,n3), cloud2 (mirror, Wisc n0-n2) and cloud3 (move target, Utah n1-n3,
# started idle); full chain at epoch 0; producer (Wisconsin n5, RATE ops/s offered, so the
# load matches CIEL's); after MOVE_AT s CorfuCli move-mirror cloud2 -> cloud3 (phases in
# corfu_reconfig.csv: seal/activate/install ms, startedAtMillis).
#
# Env: RATE=896 MOVE_AT=36 THREADS=60 INFLIGHT=4 RUNTIME=180 CORFU_ENGINE=raft
#      READ_CONSISTENCY=committed CORFU_MOUNT_OPTS=nobarrier,commit=60
# Runtime: ~4.5 min (~2 min with SMOKE=1).
AE_USES_CORFU=1
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_REMOTE"); ECHO_NODE=$PRODUCER_REMOTE

ae_begin fig11 corfu_move
param RATE 896
param MOVE_AT "$(smoke 36 20)"
param THREADS 60
param INFLIGHT 4
param RUNTIME "$(smoke 180 60)"
param CORFU_ENGINE raft
param READ_CONSISTENCY committed
param CORFU_MOUNT_OPTS nobarrier,commit=60
param TOPIC bench-data
param SIZE 4096
param MAX_RECORDS 1000000
export CORFU_ENGINE CORFU_MOUNT_OPTS
export CORFU_JAVA_OPTS="-Dcorfu.read.consistency=$READ_CONSISTENCY ${CORFU_EXTRA_JAVA_OPTS:-}"
ACTIVE_CLOUDS=""
ZK=$WISC_ZK:2181          # producer refreshes its layout from its own site's ZK member
ADMIN_ZK=$CLEM_ZK:2181    # CorfuCli
PARTICIPANTS=("${ALL_CORFU_NODES[@]}" "$PRODUCER_REMOTE" "$CONTROL_NODE")

# Hint: CIEL's steady throughput in Fig 9 is the load to offer.
fig09_ts=$(ls "$RESULTS_ROOT"/fig09/fuzzy/sky_producer_*_timeseries.csv 2>/dev/null | head -1 || true)
if [ -n "$fig09_ts" ]; then
  python3 "$AE_EXP_DIR/summarize.py" rate "$fig09_ts" "$RATE" || true
fi

ae_conf --profile default
ae_prepare

corfu_preflight
corfu_topology
AE_REMOUNTED=1
prepare_storage_mounts
start_corfu_infra

start_corfu_cluster "$TOPIC" "$ADMIN_ZK"
create_corfu_stream "$TOPIC" "$ADMIN_ZK" true
event stream_created
sleep 10
corfu_status "$TOPIC" "$ADMIN_ZK"

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" corfu false "$MAX_RECORDS" "$SIZE" "$ZK" "$RATE" "$INFLIGHT"

sleep "$MOVE_AT"
event reconfig_start
corfu_move_mirror "$TOPIC" "$ADMIN_ZK" "$SKYLOG_HOME/corfu_reconfig.csv"
event move_end
corfu_status "$TOPIC" "$ADMIN_ZK" || true

sleep $((RUNTIME - MOVE_AT + 15))
stop_producers

summary() {
  summ_producer
  summ_tput_gap
  if [ -f "$RUN_DIR/corfu_reconfig.csv" ]; then echo " corfu_reconfig.csv:"; sed 's/^/   /' "$RUN_DIR/corfu_reconfig.csv"; fi
  echo " paper: Corfu's throughput stalls during seal+activate+install; CIEL (fig09 fuzzy) does not"
  summ_events
}
ae_finish summary
