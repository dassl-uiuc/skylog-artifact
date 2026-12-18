#!/bin/bash
# One-line progress of run_all.sh (see artifact/experiments/status.py for exit codes).
exec python3 "$(dirname "$0")/experiments/status.py" "$@"
