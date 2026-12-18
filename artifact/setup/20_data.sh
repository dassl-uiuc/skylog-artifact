#!/bin/bash
# Step 20: a local /data file system on every node (Kafka logs, ZooKeeper, Corfu storage,
# the deployed artifact in /data/skylog-ae), owned by the ssh user.
# Uses an existing /data mount, else an existing emulab LVM volume, else CloudLab's
# mkextrafs.pl, else a plain directory on the root disk.
source "$(dirname "$0")/lib.sh"
log "Step 20: /data"
on_all "set -e
U=$SSH_USER
if mountpoint -q /data; then
  echo \"/data already mounted (\$(findmnt -no SOURCE /data))\"
else
  lv=\$(ls /dev/mapper/emulab-* 2>/dev/null | head -1 || true)
  if [ -n \"\$lv\" ]; then
    blkid \"\$lv\" >/dev/null 2>&1 || sudo mkfs.ext4 -q \"\$lv\"
    sudo mkdir -p /data && sudo mount \"\$lv\" /data
    grep -q ' /data ' /etc/fstab || echo \"\$lv /data ext4 defaults 0 2\" | sudo tee -a /etc/fstab >/dev/null
    echo \"mounted \$lv on /data\"
  elif [ -x /usr/local/etc/emulab/mkextrafs.pl ] && sudo /usr/local/etc/emulab/mkextrafs.pl -f /data; then
    echo 'created /data with mkextrafs.pl'
  else
    sudo mkdir -p /data; echo 'WARNING: /data is a directory on the root disk'
  fi
fi
sudo chown \$U /data
mkdir -p /data/skylog-ae/conf /data/skylog-ae/target /data/skylog-ae/scripts /data/logs
echo \"/data: \$(df -h /data | awk 'NR==2{print \$4\" free\"}')\""
log "Step 20 OK"
