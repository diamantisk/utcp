#!/usr/bin/env bash
set -euo pipefail

# Spin up two gateway nodes locally with mesh peering.
# Node1: 127.0.0.1:50051 (metrics 9090)
# Node2: 127.0.0.1:50052 (metrics 9091), peers to Node1

export RUST_LOG="${RUST_LOG:-info}"

cleanup() {
  echo "\nShutting down gateways..."
  [[ -f /tmp/utcp_gw1.pid ]] && kill "$(cat /tmp/utcp_gw1.pid)" 2>/dev/null || true
  [[ -f /tmp/utcp_gw2.pid ]] && kill "$(cat /tmp/utcp_gw2.pid)" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "Starting gateway #1 ..."
UTCP_ADDR=127.0.0.1:50051 UTCP_METRICS_ADDR=127.0.0.1:9090 \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_gw1.pid

sleep 1

echo "Starting gateway #2 (peers to #1) ..."
UTCP_ADDR=127.0.0.1:50052 UTCP_METRICS_ADDR=127.0.0.1:9091 UTCP_PEERS=http://127.0.0.1:50051 \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_gw2.pid

echo "Gateways started. Metrics: 9090 (gw1), 9091 (gw2). Press Ctrl+C to stop."
wait

