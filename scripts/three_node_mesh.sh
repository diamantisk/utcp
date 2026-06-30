#!/usr/bin/env bash
set -euo pipefail

# Spin up three gateway nodes locally in a line topology to demo multi-hop routing.
# Defaults use 50061/62/63 to avoid conflicts.
# A: 127.0.0.1:50061 (metrics 9090)
# B: 127.0.0.1:50062 (metrics 9091), peers to A
# C: 127.0.0.1:50063 (metrics 9092), peers to B
# Then start an echo worker on A and invoke from C to exercise A<->B<->C routing.

export RUST_LOG="${RUST_LOG:-info}"

GW_A="${GW_A:-127.0.0.1:50061}"
GW_B="${GW_B:-127.0.0.1:50062}"
GW_C="${GW_C:-127.0.0.1:50063}"
METRICS_A="${METRICS_A:-127.0.0.1:10090}"
METRICS_B="${METRICS_B:-127.0.0.1:10091}"
METRICS_C="${METRICS_C:-127.0.0.1:10092}"

cleanup() {
  echo "\nShutting down processes..."
  for f in /tmp/utcp_gw1.pid /tmp/utcp_gw2.pid /tmp/utcp_gw3.pid /tmp/utcp_echo.pid; do
    [[ -f "$f" ]] && kill "$(cat "$f")" 2>/dev/null || true
  done
}
trap cleanup EXIT INT TERM

# Start B first (will be hub) - no peers yet
echo "Starting gateway B (${GW_B}) (hub) ..."
UTCP_NODE_ID=node-B UTCP_ADDR="${GW_B}" UTCP_METRICS_ADDR="${METRICS_B}" \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_gw2.pid

echo "Waiting for B to be ready ..."
sleep 3

# A peers to B - will get peer list including C when C joins
echo "Starting gateway A (${GW_A}) (peers to B) ..."
UTCP_NODE_ID=node-A UTCP_ADDR="${GW_A}" UTCP_METRICS_ADDR="${METRICS_A}" UTCP_PEERS="http://${GW_B}" \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_gw1.pid

echo "Waiting for A to connect to B ..."
sleep 2

# C peers to B - will get peer list including A, and B will broadcast NodeHello{C} to A
echo "Starting gateway C (${GW_C}) (peers to B) ..."
UTCP_NODE_ID=node-C UTCP_ADDR="${GW_C}" UTCP_METRICS_ADDR="${METRICS_C}" UTCP_PEERS="http://${GW_B}" \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_gw3.pid

echo "Waiting for full mesh auto-discovery (NodeHello + routing table) ..."
sleep 4

echo "Starting echo worker on A ..."
UTCP_ADDR="http://${GW_A}" cargo run -p tool-echo &
echo $! > /tmp/utcp_echo.pid

echo "Give the worker time to register and gossip ..."
sleep 3

if command -v grpcurl >/dev/null 2>&1; then
  # First, check ListTools on C and ensure echo.v1 is visible (lazy refresh will kick in)
  echo "Checking ListTools on C (${GW_C}) ..."
  LT_JSON=$(grpcurl -plaintext -d '{}' -import-path proto -proto utcp/v1/utcp.proto "${GW_C}" utcp.v1.UTCPServiceV1/ListTools || echo '{}')
  echo "ListTools initial: ${LT_JSON}"
  if ! echo "${LT_JSON}" | grep -q 'echo.v1'; then
    echo "echo.v1 not yet visible on C, retrying briefly (readiness backoff) ..."
    for i in 1 2 3; do
      sleep 0.2
      LT_JSON=$(grpcurl -plaintext -d '{}' -import-path proto -proto utcp/v1/utcp.proto "${GW_C}" utcp.v1.UTCPServiceV1/ListTools || echo '{}')
      echo "ListTools attempt $i: ${LT_JSON}"
      if echo "${LT_JSON}" | grep -q 'echo.v1'; then break; fi
    done
  fi

  echo "Invoking echo.v1 via C (multi-hop expected) ..."
  scripts/invoke_echo.sh "${GW_C}" "hello multi-hop" 2 5 || true
  echo "You can also invoke manually with scripts/invoke_echo.sh ${GW_C} 'text'"
else
  echo "grpcurl not found; skipping invocation demo. Install grpcurl to test calls."
fi

if [[ -n "${RUN_FOR_SECONDS:-}" ]]; then
  echo "Running for ${RUN_FOR_SECONDS}s to capture logs, then exiting..."
  sleep "${RUN_FOR_SECONDS}"
  exit 0
fi

echo "Gateways running. Metrics: ${METRICS_A#*:} (A), ${METRICS_B#*:} (B), ${METRICS_C#*:} (C). Press Ctrl+C to stop."
wait
