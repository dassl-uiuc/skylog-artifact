#!/bin/bash
# Fig 12: producer throughput when the home cloud fails and the stream recovers onto the
# mirror.
#
# Flow: create stream on cloud1 -> dup cloud1->MIRROR ->
# producer (Wisconsin n5) -> after OUTAGE_AT s stop every cloud1 broker + its ZooKeeper and
# the cloud1 OrderReplicator -> after RECOVER_AFTER s POST /admin/streams/recover -> run on.
# NOTE: the paper's "controller detects the failure" is emulated: this script calls /recover
# RECOVER_AFTER seconds after the outage (no failure detector exists in the code base).
# The AdminServer only knows cloud1 and MIRROR (recoverStream picks the new home among all
# configured clouds, so an idle extra cloud would win).
#
# Env: THREADS=25 SIZE=4096 RUNTIME=120 OUTAGE_AT=30 RECOVER_AFTER=5 POST=90 MIRROR=cloud3
#      TOPIC=bench-data MAX_RECORDS=500000
# Nodes: cloud1 + MIRROR brokers, producer Wisc n5, replicator Clem n4.
# Runtime: ~3 min (~1.5 min with SMOKE=1).
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_REMOTE"); ECHO_NODE=$PRODUCER_REMOTE

ae_begin fig12 outage
param THREADS 25
param SIZE 4096
param RUNTIME "$(smoke 120 70)"
param OUTAGE_AT "$(smoke 30 20)"
param RECOVER_AFTER 5
param POST "$(smoke 90 40)"
param MIRROR cloud3
param TOPIC bench-data
param MAX_RECORDS 500000
case "$MIRROR" in cloud2|cloud3) ;; *) die "MIRROR must be cloud2 or cloud3" ;; esac
ACTIVE_CLOUDS="cloud1 $MIRROR"
read -r -a C1NODES <<< "$(cloud_nodes cloud1)"
PARTICIPANTS=("$REPLICATOR_NODE" "$PRODUCER_REMOTE" "${C1NODES[@]}")

ae_conf --clouds "cloud1,$MIRROR" --profile default
ae_prepare

start_skylog_infra
create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created
dup_topic "$TOPIC" cloud1 "$MIRROR" true
event dup_done

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" order false "$MAX_RECORDS" "$SIZE" "$WISC_ZK:2181"

sleep "$OUTAGE_AT"
event outage "cloud1 brokers+zk+replicator stopped"
stop_order_replicator "$TOPIC" "$REPLICATOR_NODE" KILL &
stop_kafka_cloud cloud1
wait
event outage_done

sleep "$RECOVER_AFTER"
event recover
recover_topic "$TOPIC" cloud1
event recover_done

sleep "$POST"
stop_producers

summary() {
  summ_producer
  summ_tput_gap
  echo " paper: throughput drops to 0 at the outage and returns after /recover (new home = $MIRROR)"
  summ_events
}
ae_finish summary
