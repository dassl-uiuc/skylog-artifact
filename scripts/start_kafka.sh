#!/bin/bash
# Node-side: start one Kafka broker (ZooKeeper mode, Kafka 3.9.1).
# Usage: start_kafka.sh <advertised-ip> <broker-id> <port> <zk-connect> [tuned=true|false]
set -euo pipefail
NODE=$1
BROKER_ID=$2
PORT=$3
ZK_CONNECT=$4
TUNED=${5:-false}

source "$(dirname "$0")/common.sh"

mkdir -p "$DATA_DIR" "$LOG_DIR"
CONF=$SKYLOG_HOME/kafka-server.properties
cp "$KAFKA_HOME/config/server.properties" "$CONF"

set_prop() { # <key> <value>: replace (incl. commented-out) or append
  if grep -qE "^#?$1=" "$CONF"; then
    sed -i -E "s|^#?$1=.*|$1=$2|" "$CONF"
  else
    echo "$1=$2" >> "$CONF"
  fi
}
set_prop broker.id "$BROKER_ID"
set_prop log.dirs "$DATA_DIR"
set_prop listeners "PLAINTEXT://${NODE}:${PORT}"
set_prop advertised.listeners "PLAINTEXT://${NODE}:${PORT}"
set_prop zookeeper.connect "$ZK_CONNECT"
set_prop default.replication.factor 3
set_prop min.insync.replicas 2
# Tuned brokers (KAFKA_TUNED=true; Fig 7/8 only), as configured for the paper's Fig 7/8. The
# 4 MB socket buffers matter: with Kafka's ~100 KB default one cross-cloud connection cannot
# carry the ~20 MB/s the data replicator needs. The other figures use Kafka's defaults.
if [ "$TUNED" = "true" ]; then
set_prop message.max.bytes 1073741824
set_prop replica.fetch.max.bytes 1073741824
set_prop socket.send.buffer.bytes 4194304
set_prop socket.receive.buffer.bytes 4194304
set_prop log.message.timestamp.type LogAppendTime
fi
# A stray client must not be able to create a topic (it would get 1 partition / RF=1 and
# survive a data-dir wipe because the metadata lives in ZooKeeper).
set_prop auto.create.topics.enable false

nohup "$KAFKA_HOME/bin/kafka-server-start.sh" "$CONF" > "$LOG_DIR/kafka.log" 2>&1 < /dev/null &
echo ">>> broker $BROKER_ID starting on $NODE:$PORT (zk $ZK_CONNECT)"
