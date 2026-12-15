#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
root=$PWD
export LD_LIBRARY_PATH="$root/dart/libs${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
(cd server; export PYTHONPATH="$PWD"; exec ../.venv/bin/python -m synapse.app.homeserver -c homeserver.yaml) > server/run.log 2>&1 &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true' EXIT
for n in {1..120}; do
  if curl -fsS http://127.0.0.1:18081/_matrix/client/versions >/dev/null 2>&1; then
    cd "$root/web"; exec_timeout=180; timeout "$exec_timeout" node run.mjs
    exit
  fi
  kill -0 "$server_pid" || { tail -20 server/run.log; exit 1; }
  sleep 0.25
done
echo 'Synapse did not become ready'; exit 1
