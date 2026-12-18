#!/bin/bash
# Fig 8: end-to-end latency of a migrating application, CIEL (order mode) vs the
# DataReplicator baseline (data mode, labelled "MM"/"Datarep" in the paper).
#
# Fig 8 uses e2elatency_distribution_cloud2.csv (mirror before the move) and _cloud3.csv
# (after the move). Fig 7 has its own run (experiments/fig07, no move).
#
# Flow:
#   create stream on cloud1 (1 shard, RF 3)
#   order: dup cloud1->cloud2 (AdminServer starts the OrderReplicator, batch ORDER_BATCH)
#   data:  dup cloud1->cloud2 without replicator; DataReplicator (batch DATAREP_BATCH)
#   consumers on cloud1 and cloud2 (--latency), producer + echo server in Clemson
#   after MOVE_AT s: stop the cloud2 consumer, read its checkpoint
#   order: collapse cloud2->cloud1, dup cloud1->cloud3   (= move mirror cloud2 -> cloud3)
#   cloud3 consumer resumes from the checkpoint (data mode: reads remotely from cloud2)
#
# Usage: run.sh [order|data|both]     (default both)
# Env (paper defaults): THREADS=20 SIZE=4096 RUNTIME=300 MAX_RECORDS=1000000 MOVE_AT=30
#   TOPIC=bench-data-order ORDER_BATCH=70 DATAREP_BATCH=70 SAMPLE_EVERY=1500; SMOKE=1 = 60 s run.
# Nodes: Clem n0,n1,n3 + Wisc n0-n2 + Utah n1-n3 brokers; producer Clem n5; consumers
#   Clem n2 / Wisc n3 / Utah n4; replicator Clem n4; AdminServer on the control host.
# Runtime: ~7 min per mode (~2 min with SMOKE=1).
MODE=${1:-both}
if [ "$MODE" = "both" ]; then
  bash "$0" order && bash "$0" data
  exit $?
fi
case "$MODE" in order|data) ;; *) echo "usage: $0 [order|data|both]" >&2; exit 2 ;; esac

ACTIVE_CLOUDS="cloud1 cloud2 cloud3"
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_HOME"); ECHO_NODE=$PRODUCER_HOME

ae_begin fig08 "$MODE"
param THREADS 20
param SIZE 4096
param RUNTIME "$(smoke 300 60)"
param MAX_RECORDS 1000000
param MOVE_AT "$(smoke 30 20)"
param TOPIC bench-data-order
param ORDER_BATCH 70
param DATAREP_BATCH 70
param SAMPLE_EVERY 1500
param KAFKA_TUNED true
export KAFKA_TUNED
C1=$CLOUD1_CONSUMER; C2=$CLOUD2_CONSUMER; C3=$CLOUD3_CONSUMER
MAXR=$((MAX_RECORDS * THREADS))
PARTICIPANTS=("$C1" "$C2" "$C3" "$REPLICATOR_NODE" "$PRODUCER_HOME")

ae_conf --clouds cloud1,cloud2,cloud3 --profile fig7_8
ae_prepare

start_skylog_infra
start_echo_server

create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created
sleep 5

if [ "$MODE" = "order" ]; then
  dup_topic "$TOPIC" cloud1 cloud2 true "$ORDER_BATCH"
else
  dup_topic "$TOPIC" cloud1 cloud2 false
  start_data_replicator "$TOPIC" cloud1 cloud2 "$DATAREP_BATCH" "$DATAREP_BATCH"
fi
event dup_cloud2

start_skylog_consumer cloud1 "$THREADS" "$C1" "$TOPIC" "$RUNTIME" "$MODE" true "$CLOUD1_ZK:2181" "$MAXR" 0 "--sample-every $SAMPLE_EVERY"
start_skylog_consumer cloud2 "$THREADS" "$C2" "$TOPIC" "$RUNTIME" "$MODE" true "$CLOUD2_ZK:2181" "$MAXR" 0 "--sample-every $SAMPLE_EVERY"
sleep 5

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" "$MODE" true "$MAX_RECORDS" "$SIZE" "$CLOUD1_ZK:2181"

sleep "$MOVE_AT"
event move_start
stop_skylog_consumer cloud2 "$THREADS" "$C2"
if [ "$MODE" = "order" ]; then
  event collapse
  collapse_topic "$TOPIC" cloud2 cloud1
  dup_topic "$TOPIC" cloud1 cloud3 true "$ORDER_BATCH"
fi
event move_end

ckpt=$(get_consumer_checkpoint "$C2")
[ -n "$ckpt" ] || die "cloud2 consumer wrote no checkpoint.txt on $C2"
log "cloud3 consumer resumes from checkpoint $ckpt"
extra="--sample-every $SAMPLE_EVERY"
[ "$MODE" = "data" ] && extra+=" --read-from-cloud cloud2"
start_skylog_consumer cloud3 "$THREADS" "$C3" "$TOPIC" $((RUNTIME - MOVE_AT)) "$MODE" true "$CLOUD3_ZK:2181" "$MAXR" "$ckpt" "$extra"
event consumer3_start "offset=$ckpt"

wait_for_consumers_completion $((RUNTIME * 2 + 120)) "cloud1:$C1:$THREADS" "cloud3:$C3:$THREADS" \
  || die "consumers did not finish in time (truncated run; results incomplete)"
stop_producers
stop_echo_server

summary() {
  python3 "$AE_EXP_DIR/e2e_dist.py" "$RUN_DIR"
  summ_producer
  summ_e2e
  echo " paper (C->W->U): pre-move p50 CIEL ~30 ms vs Datarep ~41 ms; post-move p50 CIEL ~45 ms vs Datarep ~100 ms"
  summ_events
}
ae_finish summary
