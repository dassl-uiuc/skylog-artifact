#!/bin/bash
# Fig 13(b): OrderReplicator failure. Producer and both consumers keep running; the mirror
# consumer stalls while the replicator is down and catches up after it restarts from its
# checkpoint.
#
# Flow:
#   create stream on cloud1 -> dup cloud1->MIRROR (admin starts the OrderReplicator)
#   consumers on cloud1 (Clem n2) and MIRROR (its consumer node), producer (Wisconsin n5)
#   after FAIL_AT s kill the OrderReplicator; after RESTART_AFTER s restart it from
#   order_replicator_checkpoint.txt (scripted restart).
#
# Env: THREADS=25 SIZE=4096 RUNTIME=120 FAIL_AT=30 RESTART_AFTER=10 FAIL_SIGNAL=TERM
#      MIRROR=cloud3 TOPIC=bench-data MAX_RECORDS=500000 REMOTE_FALLBACK=true
#      REMOTE_FALLBACK: while no order metadata arrives, the mirror reader fetches records from
#      the home cloud (slow remote reads, as in the paper) instead of stalling.
# Runtime: ~3 min (~1.5 min with SMOKE=1).
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_REMOTE"); ECHO_NODE=$PRODUCER_REMOTE

ae_begin fig13b replicator_fail
param THREADS 25
param SIZE 4096
param RUNTIME "$(smoke 120 60)"
param FAIL_AT "$(smoke 30 20)"
param RESTART_AFTER 10
param FAIL_SIGNAL TERM
param MIRROR cloud3
param TOPIC bench-data
param MAX_RECORDS 500000
param REMOTE_FALLBACK true
export CONSUMER_JAVA_OPTS="-Dskylog.reader.remoteFallback=$REMOTE_FALLBACK"
case "$MIRROR" in cloud2|cloud3) ;; *) die "MIRROR must be cloud2 or cloud3" ;; esac
ACTIVE_CLOUDS="cloud1 $MIRROR"
C1=$CLOUD1_CONSUMER
CM=$(cloud_consumer "$MIRROR")
MAXR=$((MAX_RECORDS * THREADS))
PARTICIPANTS=("$REPLICATOR_NODE" "$PRODUCER_REMOTE" "$C1" "$CM")

ae_conf --clouds "cloud1,$MIRROR" --profile default
ae_prepare

start_skylog_infra
create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created
dup_topic "$TOPIC" cloud1 "$MIRROR" true
event dup_done

start_skylog_consumer cloud1 "$THREADS" "$C1" "$TOPIC" "$RUNTIME" order false "$CLOUD1_ZK:2181" "$MAXR"
start_skylog_consumer "$MIRROR" "$THREADS" "$CM" "$TOPIC" "$RUNTIME" order false "$(cloud_zk "$MIRROR"):2181" "$MAXR"
sleep 5

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" order false "$MAX_RECORDS" "$SIZE" "$WISC_ZK:2181"

sleep "$FAIL_AT"
event replicator_kill "SIG$FAIL_SIGNAL"
stop_order_replicator "$TOPIC" "$REPLICATOR_NODE" "$FAIL_SIGNAL"

sleep "$RESTART_AFTER"
ckpt=$(get_replicator_checkpoint "$REPLICATOR_NODE")
[ -n "$ckpt" ] || die "no order_replicator_checkpoint.txt on $REPLICATOR_NODE"
event replicator_restart "offset=$ckpt"
start_order_replicator cloud1 "$MIRROR" "$TOPIC" "$ckpt"

wait_for_consumers_completion $((RUNTIME + 120)) "cloud1:$C1:$THREADS" "$MIRROR:$CM:$THREADS" \
  || die "consumers did not finish in time (truncated run; results incomplete)"
stop_producers

summary() {
  summ_producer
  echo " paper: producer and cloud1 consumer unaffected; $MIRROR consumer stalls while the replicator is down, then catches up"
  summ_events
}
ae_finish summary
