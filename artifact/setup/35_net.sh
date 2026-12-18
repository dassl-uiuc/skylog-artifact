#!/bin/bash
# Step 35: let sockets use large buffers. The brokers ask for 4 MB socket buffers (the paper's
# Fig 7/8 configuration), but Linux silently caps an explicit SO_RCVBUF /
# SO_SNDBUF at net.core.{r,w}mem_max (212992 on the stock CloudLab image). With the cap, one
# cross-cloud connection cannot carry the ~20 MB/s the MirrorMaker-style data replicator needs,
# its backlog grows, and the baseline's mirror latency in Fig 7/8 climbs to seconds.
source "$(dirname "$0")/lib.sh"
log "Step 35: socket buffer limits"
on_all 'set -e
conf=/etc/sysctl.d/90-skylog-ae.conf
want="net.core.rmem_max = 8388608
net.core.wmem_max = 8388608"
if [ "$(cat $conf 2>/dev/null)" != "$want" ]; then echo "$want" | sudo tee $conf >/dev/null; fi
sudo sysctl -q -p $conf
echo "rmem_max=$(sysctl -n net.core.rmem_max) wmem_max=$(sysctl -n net.core.wmem_max)"'
log "Step 35 OK"
