#!/bin/bash
# Node-side: stop the broker and the colocated ZooKeeper, wipe data.
source "$(dirname "$0")/common.sh"

"$KAFKA_HOME/bin/kafka-server-stop.sh" >/dev/null 2>&1 || true
pkill -f '[z]ookeeper-cloud[0-9]-[0-9].properties' 2>/dev/null || true
sleep 3
pkill -9 -f '[k]afka.Kafka' 2>/dev/null || true
pkill -9 -f '[z]ookeeper-cloud[0-9]-[0-9].properties' 2>/dev/null || true
sleep 1

rm -rf "$DATA_DIR" "$ZOOKEEPER_DATA_DIR" /tmp/kafka-logs /tmp/zookeeper "$LOG_DIR/kafka.log" "$LOG_DIR/zk.log" 2>/dev/null || true
echo ">>> kafka+zk stopped on $(hostname -s)"
