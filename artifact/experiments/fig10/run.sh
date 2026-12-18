#!/bin/bash
# Fig 10, "local disks" group: MC-Corfu end-to-end latency on a two-cloud chain
# (home Clemson, mirror Wisconsin), the comparator for CIEL's mirror latency.
# The CIEL bar of the same group is Fig 7's mirror line: it is read from
# artifact/results/fig07_08/order/e2elatency_distribution_cloud2.csv, so run fig07_08 first.
# The "object store" group needs AWS S3 + Azure Blob + RDS and is NOT reproduced (the plot
# shows the paper's bars, hatched).
#
# Flow:
#   control-plane ZK + sequencers, Corfu sets cloud1 (Clem n0,n1,n3) and cloud3 (Wisc n0-n2;
#   named cloud3 so file names match the SkyLog runs), stream created with the full chain at
#   epoch 0, consumers in both clouds (--latency), producer + echo server in Clemson.
# Output: e2elatency_distribution_cloud3.csv (mirror) and _cloud1.csv.
#
# Env: CORFU_ENGINE=primary_backup CORFU_RATE=5120 CORFU_WARMUP_SEC=10 CORFU_THREADS=60
#      CORFU_INFLIGHT=4 CORFU_RUNTIME=120 READ_CONSISTENCY=local CORFU_READ_MIN_ENTRIES=50
#      CORFU_MOUNT_OPTS=barrier,commit=5 (stock ext4 mount, the same as for the Kafka runs)
#      CORFU_READ_RUN=false (per-record reads, the paper's configuration)
# Runtime: ~4 min (~2 min with SMOKE=1).
export CORFU_HOME_SET=cloud1 CORFU_MIRROR_SET=cloud3 CORFU_MOVE_SET=cloud3
export CORFU_MOVE_NODES=""
AE_USES_CORFU=1
# Mirror nodes = Wisconsin brokers' machines (read from cluster.env after sourcing).
source "$(dirname "$0")/../lib.sh"
CORFU_MIRROR_NODES=("${CLOUD2_NODES[@]}")
readarray -t ALL_CORFU_NODES < <(uniq_nodes "${CORFU_HOME_NODES[@]}" "${CORFU_MIRROR_NODES[@]}")
CORFU_MIRROR_SEQ_NODE=${CORFU_MIRROR_NODES[0]}
CORFU_MOVE_SEQ_NODE=$CORFU_MIRROR_SEQ_NODE
readarray -t CORFU_SEQ_NODES < <(uniq_nodes "$CORFU_HOME_SEQ_NODE" "$CORFU_MIRROR_SEQ_NODE")
PRODUCER_NODES=("$PRODUCER_HOME"); ECHO_NODE=$PRODUCER_HOME
CH=$CLOUD1_CONSUMER        # home-side reader (Clem n2)
CMR=$CLOUD2_CONSUMER       # mirror-side reader (Wisc n3)
CORFU_CONSUMER_NODES=("$CH" "$CMR")

ae_begin fig10 corfu_local
param CORFU_ENGINE primary_backup
param CORFU_RATE 5120
param CORFU_WARMUP_SEC 10
param CORFU_THREADS 60
param CORFU_INFLIGHT 4
param CORFU_RUNTIME "$(smoke 120 40)"
param READ_CONSISTENCY local
param CORFU_READ_MIN_ENTRIES 50
param CORFU_MOUNT_OPTS barrier,commit=5
param CORFU_READ_RUN false
param TOPIC bench-data
param SIZE 4096
param MAX_RECORDS 1000000
export CORFU_ENGINE CORFU_WARMUP_SEC CORFU_MOUNT_OPTS
export CORFU_JAVA_OPTS="-Dcorfu.read.consistency=$READ_CONSISTENCY -Dcorfu.read.min.entries=$CORFU_READ_MIN_ENTRIES -Dcorfu.read.run=$CORFU_READ_RUN ${CORFU_EXTRA_JAVA_OPTS:-}"
ACTIVE_CLOUDS=""
ZK=$CLEM_ZK:2181
MAXR=$((MAX_RECORDS * CORFU_THREADS))
PARTICIPANTS=("${ALL_CORFU_NODES[@]}" "$CH" "$CMR" "$PRODUCER_HOME")

ae_conf --profile default
ae_prepare

corfu_preflight
corfu_topology
AE_REMOUNTED=1
prepare_storage_mounts
start_corfu_infra
start_echo_server

start_corfu_cluster "$TOPIC" "$ZK"
create_corfu_stream "$TOPIC" "$ZK" true
event stream_created
sleep 10
corfu_status "$TOPIC" "$ZK"

start_skylog_consumer cloud1 "$CORFU_THREADS" "$CH" "$TOPIC" "$CORFU_RUNTIME" corfu true "$CLEM_ZK:2181" "$MAXR"
start_skylog_consumer cloud3 "$CORFU_THREADS" "$CMR" "$TOPIC" "$CORFU_RUNTIME" corfu true "$WISC_ZK:2181" "$MAXR"
sleep 5

event producer_start
run_sync_producer "$CORFU_THREADS" "$TOPIC" "$CORFU_RUNTIME" corfu true "$MAX_RECORDS" "$SIZE" "$ZK" "$CORFU_RATE" "$CORFU_INFLIGHT"

wait_for_consumers_completion $((CORFU_RUNTIME * 3)) "cloud1:$CH:$CORFU_THREADS" "cloud3:$CMR:$CORFU_THREADS" \
  || die "consumers did not finish in time (truncated run; results incomplete)"
stop_producers
sleep 2
stop_echo_server

summary() {
  summ_producer
  summ_e2e
  echo " paper (local disks, C->W): MC-Corfu mirror p50 28 ms / p99 56 ms; CIEL mirror p50 30 ms / p99 41 ms (fig07/order cloud2)"
  [ -f "$RESULTS_ROOT/fig07/order/e2elatency_distribution_cloud2.csv" ] || \
    echo " NOTE: run fig07 (order) too -- the CIEL bar of this figure comes from it"
  summ_events
}
ae_finish summary
