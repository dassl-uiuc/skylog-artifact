#!/bin/bash
# Step 10: OS packages. Java 17 + lsof curl rsync chrony on every node; maven and
# python3-venv on the control host. Installs only what is missing.
source "$(dirname "$0")/lib.sh"
log "Step 10: packages"
PKG_SCRIPT='set -e
need=()
java -version 2>&1 | grep -q "version \"17" || need+=(openjdk-17-jdk-headless)
for p in lsof curl rsync chrony iproute2 $EXTRA; do dpkg -s $p >/dev/null 2>&1 || need+=($p); done
if [ ${#need[@]} -gt 0 ]; then
  echo "installing: ${need[*]}"
  sudo DEBIAN_FRONTEND=noninteractive apt-get update -qq
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq "${need[@]}" >/dev/null
fi
if ! java -version 2>&1 | grep -q "version \"17"; then
  sudo update-alternatives --set java "$(update-alternatives --list java | grep 17 | head -1)"
fi
echo "java: $(java -version 2>&1 | head -1)"'
others=()
for n in "${ALL_NODES[@]}"; do [ "$n" = "$CONTROL_NODE" ] || others+=("$n"); done
on_all "EXTRA=''; $PKG_SCRIPT" "${others[@]}"
on_all "EXTRA='maven python3-venv python3-pip unzip'; $PKG_SCRIPT; mvn -v | head -1" "$CONTROL_NODE"
log "Step 10 OK"
