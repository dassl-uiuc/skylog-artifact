#!/bin/bash
# Fig 13(a): controller (AdminServer) failure in the middle of a dup, and resume.
#
# A reader B is reading the home cloud; at PRE_MOVE_S it is stopped and restarted against
# the mirror cloud from its checkpoint, while the controller dups the stream to the mirror.
# Until the dup configuration is installed, B reads remotely from home (slow); afterwards
# it reads locally (catch-up spike, then full speed).
#   nofail: the dup completes normally (~5 s to the faster phase).
#   fail:   the dup request carries "fail": true -- the AdminServer halts after the appender
#           ACKs (logs "Simulating controller failure after N ms"); the script restarts it
#           after RESTART_DELAY_S; on start-up it finds the persisted reconfiguration
#           progress in ZooKeeper and resumes the dup (~20 s to the faster phase).
# cloud1 clients keep Kafka's default socket buffers (gen_conf --cloud1-default-buffers): B's
# remote reads of the home cloud are window-limited (~1 MB/s), slower than the append rate,
# as in the paper, so B falls behind until it reads locally.
# Admin logs: pre_failure.log / post_failure.log (fail), admin_server.log (nofail).
#
# Usage: run.sh [nofail|fail|both]   (default both)
# Env: THREADS=15 SIZE=4096 TOPIC=bench-data-sky PRE_MOVE_S=17 RESTART_DELAY_S=4 POST_S=60
#      MIRROR=cloud3 MAX_RECORDS=1000000
# Nodes: cloud1 + MIRROR brokers, producer Wisc n5, readers Clem n2 (A, B) and the MIRROR
#   consumer node (B'), replicator Clem n4, AdminServer on the control host.
# Runtime: ~2.5 min per mode.
MODE=${1:-both}
if [ "$MODE" = "both" ]; then
  bash "$0" nofail && bash "$0" fail
  exit $?
fi
case "$MODE" in nofail|fail) ;; *) echo "usage: $0 [nofail|fail|both]" >&2; exit 2 ;; esac

source "$(dirname "$0")/../lib.sh"
PRODUCER_NODES=("$PRODUCER_REMOTE"); ECHO_NODE=$PRODUCER_REMOTE

ae_begin fig13a "$MODE"
param THREADS 15
param SIZE 4096
param TOPIC bench-data-sky
param PRE_MOVE_S 17
param RESTART_DELAY_S 4
param POST_S "$(smoke 60 30)"
param MIRROR cloud3
param MAX_RECORDS 1000000
case "$MIRROR" in cloud2|cloud3) ;; *) die "MIRROR must be cloud2 or cloud3" ;; esac
FAIL=false; [ "$MODE" = "fail" ] && FAIL=true
ACTIVE_CLOUDS="cloud1 $MIRROR"
C1=$CLOUD1_CONSUMER
CM=$(cloud_consumer "$MIRROR")
RUNTIME=$((10 + PRE_MOVE_S + POST_S + 60))     # upper bound; everything is stopped explicitly
MAXR=$((MAX_RECORDS * THREADS))
PARTICIPANTS=("$REPLICATOR_NODE" "$PRODUCER_REMOTE" "$C1" "$CM")

ae_conf --clouds "cloud1,$MIRROR" --profile default --cloud1-default-buffers
ae_prepare

start_skylog_infra admin_server.log
create_topic_with_admin "$TOPIC" cloud1 1 3
event stream_created

event producer_start
run_sync_producer "$THREADS" "$TOPIC" "$RUNTIME" order false "$MAX_RECORDS" "$SIZE" "$WISC_ZK:2181"
sleep 10

# Reader A (run id 1) keeps reading home; reader B (run id 15) is the one that moves.
start_skylog_consumer cloud1 1 "$C1" "$TOPIC" "$RUNTIME" order false "$CLOUD1_ZK:2181" "$MAXR"
start_skylog_consumer cloud1 "$THREADS" "$C1" "$TOPIC" "$RUNTIME" order false "$CLOUD1_ZK:2181" "$MAXR"
event readers_start

sleep "$PRE_MOVE_S"
stop_skylog_consumer cloud1 "$THREADS" "$C1"
ckpt=$(get_consumer_checkpoint "$C1")
[ -n "$ckpt" ] || die "reader B wrote no checkpoint.txt on $C1"

event dup "fail=$FAIL"
( dup_topic "$TOPIC" cloud1 "$MIRROR" true "" "$FAIL" || warn "dup request ended without a 2xx (expected when fail=true)" ) &
dup_pid=$!
# B' reads the mirror's view immediately (remote reads from home until the dup is installed).
start_skylog_consumer "$MIRROR" "$THREADS" "$CM" "$TOPIC" $((POST_S + 30)) order false "$(cloud_zk "$MIRROR"):2181" "$MAXR" "$ckpt"
event reader_b_mirror_start "offset=$ckpt"

if [ "$FAIL" = "true" ]; then
  for _ in $(seq 120); do admin_alive || break; sleep 0.5; done
  admin_alive && die "AdminServer did not fail within 60 s of the dup request with fail=true"
  event controller_fail
  sleep "$RESTART_DELAY_S"
  rsh "$ADMIN_NODE" "cd $SKYLOG_HOME && mv admin_server.log pre_failure.log"
  event admin_restart
  start_admin_server post_failure.log
  event admin_restarted
fi
wait "$dup_pid" || true

sleep "$POST_S"
stop_skylog_consumer "$MIRROR" "$THREADS" "$CM"
stop_skylog_consumer cloud1 1 "$C1"
stop_producers
if [ "$FAIL" = "true" ]; then
  rsh "$ADMIN_NODE" "grep -h 'Simulating controller failure\|Resuming\|Detected reconfiguration progress\|Skipping\|Started AdminServer' $SKYLOG_HOME/pre_failure.log $SKYLOG_HOME/post_failure.log" \
    > "$RUN_DIR/admin_resume_trace.txt" 2>/dev/null || warn "no resume trace found in admin logs"
fi

summary() {
  summ_producer
  [ -s "$RUN_DIR/admin_resume_trace.txt" ] && { echo " admin resume trace:"; sed 's/^/   /' "$RUN_DIR/admin_resume_trace.txt"; }
  echo " paper: B' ~0.96 MB/s (remote) until the dup is installed, catch-up spike, then ~1.9 MB/s;"
  echo "        ~5 s to the faster phase without failure, ~20 s with failure + resume"
  summ_events
}
ae_finish summary
