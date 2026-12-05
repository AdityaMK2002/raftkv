#!/usr/bin/env bash
# Start a local 3-node raftkv cluster with durable storage under ./data.
# Ctrl-C stops every node. Data survives restarts; `rm -rf data` wipes it.
set -euo pipefail

cd "$(dirname "$0")/.."
BIN=./bin/raftkv-server
[ -x "$BIN" ] || { echo "build first: make build" >&2; exit 1; }

PEERS=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
pids=()
trap 'kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true' EXIT INT TERM

for i in 0 1 2; do
  "$BIN" --role kv --id "$i" --peers "$PEERS" --data-dir "data/n$i" --log-level warn &
  pids+=($!)
done

cat <<EOF
3-node cluster running:  $PEERS

  curl -L -X PUT  --data 'world' http://127.0.0.1:7000/v1/keys/hello
  curl -L         http://127.0.0.1:7001/v1/keys/hello
  ./bin/raftkv-cli status -servers $PEERS

Ctrl-C to stop.
EOF
wait
