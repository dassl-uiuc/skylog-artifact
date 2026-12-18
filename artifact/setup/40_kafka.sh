#!/bin/bash
# Step 40: Kafka 3.9.1 (Scala 2.13, ZooKeeper mode) in $KAFKA_HOME on every node (node-local:
# /proj is a per-site NFS). Downloaded once into build/cache on the control host.
source "$(dirname "$0")/lib.sh"
log "Step 40: Kafka $KAFKA_VERSION in $KAFKA_HOME"
TGZ=kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz
CACHE=$AE_REPO/build/cache
mkdir -p "$CACHE"
if [ ! -s "$CACHE/$TGZ" ]; then
  for url in "https://archive.apache.org/dist/kafka/$KAFKA_VERSION/$TGZ" "https://downloads.apache.org/kafka/$KAFKA_VERSION/$TGZ"; do
    log "downloading $url"
    if curl -fL --retry 3 -o "$CACHE/$TGZ.part" "$url"; then mv "$CACHE/$TGZ.part" "$CACHE/$TGZ"; break; fi
  done
  [ -s "$CACHE/$TGZ" ] || die "could not download $TGZ"
fi
tar tzf "$CACHE/$TGZ" >/dev/null || die "$CACHE/$TGZ is corrupt; delete it and re-run"
JAR=libs/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.jar
need=()
for n in "${ALL_NODES[@]}"; do
  rsh "$n" "test -f $KAFKA_HOME/$JAR && test -x $KAFKA_HOME/bin/kafka-server-start.sh" || need+=("$n")
done
log "Kafka missing on ${#need[@]} node(s)"
for n in "${need[@]}"; do
  ( rsync -a -e "ssh ${SSH_OPTS[*]}" "$CACHE/$TGZ" "$SSH_USER@$n:/data/" && \
    rsh "$n" "set -e; rm -rf $KAFKA_HOME; tar xzf /data/$TGZ -C /data; rm -f /data/$TGZ; test -f $KAFKA_HOME/$JAR" ) &
done
fail=0; for _ in "${need[@]}"; do wait -n || fail=1; done
[ $fail -eq 0 ] || die "Kafka install failed on some node"
on_all "test -f $KAFKA_HOME/$JAR && grep -q '^zookeeper.connect=' $KAFKA_HOME/config/server.properties && echo ok"
log "Step 40 OK"
