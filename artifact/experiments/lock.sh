# shellcheck shell=bash
# Cluster lock: one experiment at a time on the cluster, across every checkout and login
# session on the control host. Sourced by lib.sh, run_all.sh, reset.sh and doctor.sh.
#
# The lock is flock(1) on $AE_LOCK (held for as long as the holder, or any child that
# inherited it, is alive; it frees itself when they exit). $AE_OWNER describes the holder:
# who, since when, what, which checkout, and that checkout's status file.
AE_LOCK=${AE_LOCK:-/tmp/skylog-ae.lock}
AE_OWNER=${AE_LOCK%.lock}.owner

# Who is running: $AE_USER if the reviewer set it, else the ssh client address.
ae_who() {
  if [ -n "${AE_USER:-}" ]; then echo "$AE_USER"
  elif [ -n "${SSH_CLIENT:-}" ]; then echo "ssh session from ${SSH_CLIENT%% *}"
  else echo "local session (pid $$)"; fi
}

# True if some process holds the cluster lock.
ae_lock_busy() {
  [ -e "$AE_LOCK" ] || return 1
  ! flock -n "$AE_LOCK" true 2>/dev/null
}

# One paragraph about the current holder (empty if the lock is free).
ae_lock_holder() {
  ae_lock_busy || return 0
  if [ -r "$AE_OWNER" ]; then
    local who since what checkout
    who=$(sed -n 's/^who=//p' "$AE_OWNER"); since=$(sed -n 's/^since=//p' "$AE_OWNER")
    what=$(sed -n 's/^what=//p' "$AE_OWNER"); checkout=$(sed -n 's/^checkout=//p' "$AE_OWNER")
    echo "The cluster is in use by $who since $since UTC ($what, in $checkout)."
    [ -x "$checkout/artifact/status.sh" ] && echo "Their progress: $(bash "$checkout/artifact/status.sh" --self 2>/dev/null)"
  else
    echo "The cluster is in use (no owner information)."
  fi
}

# ae_lock_acquire <what> [wait]: take the lock on fd 9 or exit 2 with the holder's details.
# With wait=1, wait for the cluster to become free instead. A no-op when the caller already
# holds it (AE_LOCK_HELD=1, exported by run_all.sh for the experiments it starts).
ae_lock_acquire() {
  local what=$1 wait=${2:-0} told=0
  [ "${AE_LOCK_HELD:-0}" = 1 ] && return 0
  exec 9>>"$AE_LOCK"
  chmod a+rw "$AE_LOCK" 2>/dev/null || true
  until flock -n 9; do
    if [ "$wait" != 1 ]; then
      ae_lock_holder >&2
      echo "Experiments share the whole cluster, so only one can run at a time. Wait until it finishes" >&2
      echo "(bash artifact/status.sh), or start yours with: bash artifact/experiments/run_all.sh --wait" >&2
      exit 2
    fi
    if [ $told = 0 ]; then ae_lock_holder; echo "Waiting for the cluster to become free (checking every 30 s) ..."; told=1; fi
    sleep 30
  done
  { echo "who=$(ae_who)"; echo "since=$(date -u '+%Y-%m-%d %H:%M:%S')"; echo "what=$what"
    echo "checkout=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"; echo "pid=$$"; } > "$AE_OWNER.tmp"
  mv -f "$AE_OWNER.tmp" "$AE_OWNER"; chmod a+rw "$AE_OWNER" 2>/dev/null || true
  export AE_LOCK_HELD=1
}
