#!/bin/bash
# Emergency stop: kills every SkyLog/Corfu JVM, the AdminServer, Kafka and ZooKeeper on all
# nodes in cluster.env. Run from the control host.
source "$(dirname "$0")/common.sh"
cluster_reset
stop_corfu_cluster
