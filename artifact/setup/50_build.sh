#!/bin/bash
# Step 50: build the jars on the control host (needs internet for Maven + the protoc plugin).
#   target/skylog-1.0-all.jar    producer/consumer/replicators/Corfu (fat jar)
#   target/skylog-1.0-admin.jar  AdminServer (Spring Boot)
source "$(dirname "$0")/lib.sh"
log "Step 50: mvn clean package"
(cd "$AE_REPO" && mvn -q clean package -DskipTests)
for j in target/skylog-1.0-all.jar target/skylog-1.0-admin.jar; do
  [ -s "$AE_REPO/$j" ] || die "$j was not built"
done
has() { unzip -l "$AE_REPO/target/$1" "*$2" >/dev/null 2>&1 || die "$1 lacks $2"; }
has skylog-1.0-all.jar org/dassl/skylog/corfu/admin/CorfuCli.class
has skylog-1.0-all.jar org/dassl/skylog/replicator/OrderReplicator.class
has skylog-1.0-admin.jar org/dassl/skylog/broker/AdminServer.class
sha256sum "$AE_REPO"/target/skylog-1.0-*.jar
log "Step 50 OK"
