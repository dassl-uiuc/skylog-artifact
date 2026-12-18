#!/bin/bash
# Starts an OrderReplicator on a remote node. Runs on the control host: called by the
# AdminServer (cwd $SKYLOG_HOME, as `bash scripts/start_order_replicator.sh ...`) and by
# scripts/common.sh:start_order_replicator (Fig 13b restart).
#
# Usage: start_order_replicator.sh <node> <src cloud> <dst cloud> <topic> <order topic> <offset> [batch]
#   batch: OrderReplicator -b (records per order batch); empty/0 = OrderReplicator default.
# Any OrderReplicator already running for <topic> on <node> is killed first.
source "$(dirname "$0")/common.sh"

address=$1
src_cloud=$2
dst_cloud=$3
topic=$4
order_topic=$5
offset=$6
batch=${7:-${ORDER_BATCH:-}}

LOG_FILE="$SKYLOG_HOME/start_order_replicator.log"
mkdir -p "$SKYLOG_HOME"
exec >> "$LOG_FILE" 2>&1
echo "=== $(date -u +%FT%T.%3NZ) start_order_replicator node=$address $src_cloud->$dst_cloud topic=$topic offset=$offset batch=${batch:-default}"

batch_flag=""
if [ -n "$batch" ] && [ "$batch" != "0" ]; then batch_flag="-b $batch"; fi

rsh "$address" "cd $SKYLOG_HOME
  f=order_replicator_${topic}.pid
  if [ -f \$f ] && kill -0 \$(cat \$f) 2>/dev/null; then kill \$(cat \$f); sleep 1; fi
  for p in \$(pgrep -f 'OrderReplicator.* -st $topic '); do [ \"\$(ps -o comm= -p \$p)\" = java ] && kill -9 \$p; done
  export SKYLOG_CONF_DIR=$SKYLOG_HOME/conf
  nohup java -cp $ALL_JAR org.dassl.skylog.replicator.OrderReplicator -sc $src_cloud -dc $dst_cloud -st $topic -dt $order_topic -ss 0 -ds 0 -o $offset $batch_flag \
    > order_replicator_${topic}_${offset}.log 2>&1 < /dev/null &
  echo \$! > \$f
  echo started pid \$(cat \$f)"
rc=$?
echo "=== exit $rc"
exit $rc
