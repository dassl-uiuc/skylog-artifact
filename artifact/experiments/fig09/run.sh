#!/bin/bash
# Fig 9: producer throughput across a mirror move with a partially failed client,
# fuzzy (CIEL's default, no seal) vs seal-based reconfiguration.
#
# Flow (no consumers; only producer throughput matters):
#   create stream on cloud1 -> dup cloud1->cloud2 -> producer (Wisconsin n5)
#   after MOVE_AT s: SIGUSR1 to the producer (one appender stops heart-beating = partial
#   client failure) -> [seal] -> collapse cloud2->cloud1 -> dup cloud1->cloud3 -> [unseal]
#   run POST more seconds, stop.
# With seal, the stream stays sealed until the failed appender's ZooKeeper session expires
# (10 s), which is the throughput gap in the figure; fuzzy has no gap.
#
# Usage: run.sh [fuzzy|seal|both]   (default both)
# Env: THREADS=25 SIZE=4096 RUNTIME=300 MOVE_AT=30 POST=60 TOPIC=bench-data MAX_RECORDS=1000000
# Nodes: 3 Kafka clusters (9 brokers), producer Wisc n5, replicator Clem n4, admin on control host.
# Runtime: ~3.5 min per mode (~2 min with SMOKE=1).
MODE=${1:-both}
if [ "$MODE" = "both" ]; then
  bash "$0" fuzzy && bash "$0" seal
  exit $?
fi
case "$MODE" in fuzzy|seal) ;; *) echo "usage: $0 [fuzzy|seal|both]" >&2; exit 2 ;; esac

ACTIVE_CLOUDS="cloud1 cloud2 cloud3"
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_REMOTE"); ECHO_NODE=$PRODUCER_REMOTE

ae_begin fig09 "$MODE"
param THREADS 25
param SIZE 4096
param RUNTIME "$(smoke 300 90)"
param MAX_RECORDS 1000000
param MOVE_AT "$(smoke 30 20)"
param POST "$(smoke 60 30)"
param TOPIC bench-data
SEAL=false; [ "$MODE" = "seal" ] && SEAL=true
PARTICIPANTS=("$REPLICATOR_NODE" "$PRODUCER_REMOTE")

ae_conf --clouds cloud1,cloud2,cloud3 --profile default
ae_prepare

start_skylog_infra
create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created
sleep 5
dup_topic "$TOPIC" cloud1 cloud2 true
event dup_cloud2

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" order false "$MAX_RECORDS" "$SIZE" "$WISC_ZK:2181"

sleep "$MOVE_AT"
event move_start
partial_stop_producers
event partial_client_failure
if [ "$SEAL" = "true" ]; then
  event seal
  seal_topic "$TOPIC"
fi
event collapse
collapse_topic "$TOPIC" cloud2 cloud1
dup_topic "$TOPIC" cloud1 cloud3 true
event dup_cloud3_done
if [ "$SEAL" = "true" ]; then
  unseal_topic "$TOPIC"
  event unseal_done
fi
event move_end

sleep "$POST"
stop_producers

summary() {
  summ_producer
  summ_tput_gap
  echo " paper: fuzzy shows no stall; seal stalls ~10-14 s (ZooKeeper session timeout of the failed appender)"
  summ_events
}
ae_finish summary
