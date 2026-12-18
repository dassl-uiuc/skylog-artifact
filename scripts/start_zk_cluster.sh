#!/bin/bash
# Node-side: start this node's member of a per-cloud ZooKeeper ensemble (colocated with brokers).
# Usage: start_zk_cluster.sh <cloud> <my-index> <comma-separated ensemble IPs>
set -euo pipefail
CLUSTER=$1
NODE_ID=$2
SERVERS=$3

source "$(dirname "$0")/common.sh"

mkdir -p "$ZOOKEEPER_DATA_DIR" "$LOG_DIR"
CONF=$SKYLOG_HOME/zookeeper-$CLUSTER-$NODE_ID.properties
{
  echo "dataDir=$ZOOKEEPER_DATA_DIR"
  echo "clientPort=2181"
  echo "maxClientCnxns=0"
  echo "admin.enableServer=false"
  echo "tickTime=2000"
  echo "initLimit=10"
  echo "syncLimit=5"
  i=0
  IFS=, read -r -a hosts <<< "$SERVERS"
  for h in "${hosts[@]}"; do echo "server.$i=$h:2888:3888"; i=$((i + 1)); done
} > "$CONF"
echo "$NODE_ID" > "$ZOOKEEPER_DATA_DIR/myid"

nohup "$KAFKA_HOME/bin/zookeeper-server-start.sh" "$CONF" > "$LOG_DIR/zk.log" 2>&1 < /dev/null &
echo ">>> zookeeper $CLUSTER.$NODE_ID starting"
