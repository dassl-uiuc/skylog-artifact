#!/bin/bash
# Fig 7 (Kafka panel, w/o Inkless): static end-to-end latency, CIEL (order mode) vs the
# DataReplicator baseline (data mode, labelled "MM"/"Datarep" in the paper).
#
# Produces e2elatency_distribution_cloud1.csv (home) and _cloud2.csv (mirror) per mode.
# The order-mode mirror is also the CIEL local-disk bar of Fig 10.
#
# Flow:
#   create stream on cloud1 (1 shard, RF 3)
#   order: dup cloud1->cloud2 (AdminServer starts the OrderReplicator, batch ORDER_BATCH)
#   data:  dup cloud1->cloud2 without replicator; DataReplicator (batch DATAREP_BATCH)
#   consumers on cloud1 and cloud2 (--latency), producer + echo server in Clemson, RUNTIME s
#
# Usage: run.sh [order|data|both]     (default both)
# Env (paper defaults): THREADS=20 SIZE=4096 RUNTIME=300 MAX_RECORDS=1000000
#   TOPIC=bench-data-order ORDER_BATCH=70 DATAREP_BATCH=70 SAMPLE_EVERY=1500; SMOKE=1 = 60 s run.
# Nodes: Clem n0,n1,n3 + Wisc n0-n2 brokers; producer Clem n5; consumers Clem n2 / Wisc n3;
#   replicator Clem n4; AdminServer on the control host.
# Runtime: ~6 min per mode (~3 min with SMOKE=1).
MODE=${1:-both}
if [ "$MODE" = "both" ]; then
  bash "$0" order && bash "$0" data
  exit $?
fi
case "$MODE" in order|data) ;; *) echo "usage: $0 [order|data|both]" >&2; exit 2 ;; esac

ACTIVE_CLOUDS="cloud1 cloud2"
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_HOME"); ECHO_NODE=$PRODUCER_HOME

ae_begin fig07 "$MODE"
param THREADS 20
param SIZE 4096
param RUNTIME "$(smoke 300 60)"
param MAX_RECORDS 1000000
param TOPIC bench-data-order
param ORDER_BATCH 70
param DATAREP_BATCH 70
param SAMPLE_EVERY 1500
param KAFKA_TUNED true
export KAFKA_TUNED
C1=$CLOUD1_CONSUMER; C2=$CLOUD2_CONSUMER
MAXR=$((MAX_RECORDS * THREADS))
PARTICIPANTS=("$C1" "$C2" "$REPLICATOR_NODE" "$PRODUCER_HOME")

ae_conf --clouds cloud1,cloud2 --profile fig7_8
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

wait_for_consumers_completion $((RUNTIME * 2 + 120)) "cloud1:$C1:$THREADS" "cloud2:$C2:$THREADS" \
  || die "consumers did not finish in time (truncated run; results incomplete)"
stop_producers
stop_echo_server

summary() {
  python3 "$AE_EXP_DIR/e2e_dist.py" "$RUN_DIR"
  summ_producer
  summ_e2e
  echo " paper (C->W): home p50 ~4-5 ms; mirror p50 CIEL ~30 ms vs Datarep ~41 ms"
  summ_events
}
ae_finish summary
