#!/bin/bash
# Step 60: generate conf and copy jars + scripts/ + conf/ to $SKYLOG_HOME on every node
# (including the control host, where the AdminServer runs). Prints the jar hashes per node
# and fails if any differs from the local build.
source "$(dirname "$0")/lib.sh"
log "Step 60: deploy to $SKYLOG_HOME on ${#ALL_NODES[@]} nodes"
bash "$AE_REPO/artifact/config/gen_conf.sh"
local_sha=$(cd "$AE_REPO" && sha256sum target/skylog-1.0-all.jar target/skylog-1.0-admin.jar | awk '{print $1}' | paste -sd' ')
for n in "${ALL_NODES[@]}"; do
  (
    rsh "$n" "mkdir -p $SKYLOG_HOME/target $SKYLOG_HOME/scripts $SKYLOG_HOME/conf" &&
    rsync -a -e "ssh ${SSH_OPTS[*]}" "$AE_REPO"/target/skylog-1.0-all.jar "$AE_REPO"/target/skylog-1.0-admin.jar "$SSH_USER@$n:$SKYLOG_HOME/target/" &&
    rsync -a --delete -e "ssh ${SSH_OPTS[*]}" "$AE_REPO/scripts/" "$SSH_USER@$n:$SKYLOG_HOME/scripts/" &&
    rsync -a --delete -e "ssh ${SSH_OPTS[*]}" "$AE_REPO/build/conf/" "$SSH_USER@$n:$SKYLOG_HOME/conf/"
  ) &
done
fail=0; for _ in "${ALL_NODES[@]}"; do wait -n || fail=1; done
[ $fail -eq 0 ] || die "deploy failed on some node"
bad=()
for n in "${ALL_NODES[@]}"; do
  s=$(rsh "$n" "cd $SKYLOG_HOME && sha256sum target/skylog-1.0-all.jar target/skylog-1.0-admin.jar | awk '{print \$1}' | paste -sd' '")
  printf '  %-16s all=%s admin=%s\n' "$n" "${s:0:16}" "${s:65:16}"
  [ "$s" = "$local_sha" ] || bad+=("$n")
done
[ ${#bad[@]} -eq 0 ] || die "jar hash mismatch on: ${bad[*]}"
log "Step 60 OK (all ${#ALL_NODES[@]} nodes have the same jars)"
