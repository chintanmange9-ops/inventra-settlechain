#!/usr/bin/env bash
# SettleChain cluster launcher (bash / macOS / Linux / WSL).
# Starts 3 real Node processes (A=4101, B=4102, C=4103) in the background.
# Data persists under server/data/<NODE_ID>/chain.json.
set -u
cd "$(dirname "$0")/.." || exit 1

export PEERS='A=http://127.0.0.1:4101,B=http://127.0.0.1:4102,C=http://127.0.0.1:4103'
PIDS=()
cleanup() {
  echo
  echo "Stopping cluster…"
  for pid in "${PIDS[@]}"; do kill "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
}
trap cleanup INT TERM EXIT

NODE_ID=A PORT=4101 node server/server.js &
PIDS+=($!)
NODE_ID=B PORT=4102 node server/server.js &
PIDS+=($!)
NODE_ID=C PORT=4103 node server/server.js &
PIDS+=($!)

echo "Cluster starting (nodes A=4101 B=4102 C=4103)."
echo "Open the dashboard at:  http://127.0.0.1:4101/"
echo "Press Ctrl+C to stop all three nodes."
wait
