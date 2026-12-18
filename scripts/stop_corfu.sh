#!/bin/bash
# Stops the Corfu server on this node and clears its Raft storage.

source "$(dirname "$0")/common.sh"

if [ -f $SKYLOG_HOME/corfu_server.pid ]; then
  PID=$(cat $SKYLOG_HOME/corfu_server.pid)
  if kill -0 $PID 2>/dev/null; then
    kill $PID
    for _ in $(seq 1 20); do
      kill -0 $PID 2>/dev/null || break
      sleep 0.5
    done
    kill -9 $PID 2>/dev/null || true
  fi
  rm -f $SKYLOG_HOME/corfu_server.pid
fi

# Belt and braces: a leftover process would hold the Raft port and the next run would fail to bind.
pkill -f "org.dassl.skylog.corfu.server.CorfuServer" 2>/dev/null || true
pkill -f "org.dassl.skylog.corfu.sequencer.SequencerServer" 2>/dev/null || true
rm -f $SKYLOG_HOME/corfu_sequencer.pid

rm -rf "${CORFU_DATA_DIR:?}"/*
echo ">>> Corfu stopped on $(hostname)"
