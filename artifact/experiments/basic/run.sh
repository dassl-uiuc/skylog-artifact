#!/bin/bash
# Basic functional test (~2 min): SkyLog works end to end on the three-site cluster.
#
#   create a stream on cloud1 (Clemson), dup it to cloud2 (Wisconsin; the AdminServer starts
#   the OrderReplicator), run a producer in Clemson for RUNTIME s and a reader on each cloud.
#   PASS iff both readers read exactly the records the producer appended, with no error record
#   and none out of order or duplicated (result: artifact/results/basic/functional/functional.txt).
#
# Usage: bash artifact/experiments/basic/run.sh
# Env: THREADS=10 SIZE=4096 RUNTIME=30 TOPIC=bench-basic
source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_HOME")

ae_begin basic functional
param THREADS 10
param SIZE 4096
param RUNTIME 30
param TOPIC bench-basic
ACTIVE_CLOUDS="cloud1 cloud2"
C1=$CLOUD1_CONSUMER; C2=$CLOUD2_CONSUMER
MAXR=100000000
PARTICIPANTS=("$C1" "$C2" "$REPLICATOR_NODE" "$PRODUCER_HOME")

ae_conf --clouds cloud1,cloud2 --profile default
ae_prepare

start_skylog_infra
create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created
dup_topic "$TOPIC" cloud1 cloud2 true
event dup_done

# Readers stop RUNTIME+20 s after their first record: enough to drain the producer's tail.
start_skylog_consumer cloud1 "$THREADS" "$C1" "$TOPIC" $((RUNTIME + 20)) order false "$CLOUD1_ZK:2181" "$MAXR"
start_skylog_consumer cloud2 "$THREADS" "$C2" "$TOPIC" $((RUNTIME + 20)) order false "$CLOUD2_ZK:2181" "$MAXR"
sleep 5

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" order false 100000000 "$SIZE" "$CLOUD1_ZK:2181"

wait_for_consumers_completion $((RUNTIME + 120)) "cloud1:$C1:$THREADS" "cloud2:$C2:$THREADS" \
  || die "readers did not finish in time"
stop_producers

summary() { summ_producer; }
ae_finish summary || exit 1
echo
python3 "$AE_EXP_DIR/summarize.py" functional "$RUN_DIR" cloud1 cloud2 \
  || { event failed "functional check"; exit 1; }
