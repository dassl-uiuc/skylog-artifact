#!/bin/bash
# Step 70: Python venv for the plots (artifact/.venv, artifact/plots/requirements.txt).
source "$(dirname "$0")/lib.sh"
VENV=$AE_REPO/artifact/.venv
REQ=$AE_REPO/artifact/plots/requirements.txt
log "Step 70: python venv in $VENV"
if ! python3 -c 'import ensurepip, venv' 2>/dev/null; then
  sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq python3-venv >/dev/null
fi
[ -x "$VENV/bin/python" ] || python3 -m venv "$VENV"
if ! "$VENV/bin/python" -c 'import matplotlib, pandas, numpy' 2>/dev/null; then
  "$VENV/bin/pip" install -q --upgrade pip
  if [ -f "$REQ" ]; then "$VENV/bin/pip" install -q -r "$REQ"; else "$VENV/bin/pip" install -q matplotlib pandas numpy; fi
fi
"$VENV/bin/python" -c 'import matplotlib, pandas, numpy; print("matplotlib", matplotlib.__version__, "pandas", pandas.__version__, "numpy", numpy.__version__)'
log "Step 70 OK"
