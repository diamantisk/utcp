#!/usr/bin/env bash
set -euo pipefail

# Local end-to-end demo: 1 gateway + echo + inspector + optional MCP wrapper.
# - Starts services, waits for readiness, runs a few grpcurl calls, then stays up until Ctrl+C.
# Requirements: cargo, grpcurl, (optional) npx for MCP wrapper.

GATEWAY_HOSTPORT="${GATEWAY_HOSTPORT:-127.0.0.1:50051}"
GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:50051}"
METRICS_HOSTPORT="${METRICS_HOSTPORT:-127.0.0.1:9090}"
RUN_MCP="${RUN_MCP:-auto}"   # auto|1|0

export RUST_LOG="${RUST_LOG:-info}"

need() { command -v "$1" >/dev/null 2>&1 || { echo "Missing dependency: $1"; exit 1; }; }
need cargo
need grpcurl

cleanup() {
  echo "\nShutting down demo processes..."
  for f in /tmp/utcp_demo_gw.pid /tmp/utcp_demo_echo.pid /tmp/utcp_demo_inspector.pid /tmp/utcp_demo_mcp.pid; do
    [[ -f "$f" ]] || continue
    pid=$(cat "$f" 2>/dev/null || true)
    if [[ -n "${pid}" ]]; then kill "${pid}" 2>/dev/null || true; fi
    rm -f "$f"
  done
}
trap cleanup EXIT INT TERM

echo "Starting UTCP gateway on ${GATEWAY_HOSTPORT} (metrics ${METRICS_HOSTPORT})..."
UTCP_ADDR="${GATEWAY_HOSTPORT}" UTCP_METRICS_ADDR="${METRICS_HOSTPORT}" \
  cargo run -p utcp-gateway &
echo $! > /tmp/utcp_demo_gw.pid

echo -n "Waiting for gateway to be ready"
for i in {1..60}; do
  if grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{"query":""}' \
      "${GATEWAY_HOSTPORT}" utcp.v1.UTCPServiceV1/ListTools >/dev/null 2>&1; then
    echo " ✅"
    break
  fi
  echo -n "."
  sleep 0.5
  if [[ $i -eq 60 ]]; then echo "\nGateway did not become ready in time"; exit 1; fi
done

echo "Starting echo worker..."
UTCP_ADDR="${GATEWAY_URL}" cargo run -p tool-echo &
echo $! > /tmp/utcp_demo_echo.pid

echo "Starting inspector worker..."
UTCP_ADDR="${GATEWAY_URL}" cargo run -p tool-inspector &
echo $! > /tmp/utcp_demo_inspector.pid

if [[ "${RUN_MCP}" == "1" ]] || { [[ "${RUN_MCP}" == "auto" ]] && command -v npx >/dev/null 2>&1; }; then
  echo "Starting MCP wrapper (server-everything via npx)..."
  UTCP_ADDR="${GATEWAY_URL}" MCP_COMMAND="npx" MCP_ARGS="-y,@modelcontextprotocol/server-everything" \
    cargo run -p mcp-wrapper --bin utcp_mcp_wrapper &
  echo $! > /tmp/utcp_demo_mcp.pid
else
  echo "Skipping MCP wrapper (set RUN_MCP=1 to force, requires npx)"
fi

echo "Giving workers a moment to register..."
sleep 2

set +e
echo "\n== List tools =="
grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{"query":""}' \
  "${GATEWAY_HOSTPORT}" utcp.v1.UTCPServiceV1/ListTools || true

echo "\n== Invoke echo.v1 =="
scripts/invoke_echo.sh "${GATEWAY_HOSTPORT}" "hello demo" 2 5 || true

echo "\n== Inspector list =="
scripts/invoke_inspector_list.sh "${GATEWAY_HOSTPORT}" || true

echo "\n== Inspector call -> echo.v1 =="
scripts/invoke_inspector_call.sh "${GATEWAY_HOSTPORT}" "echo.v1" "demo from inspector" 3 || true
set -e

echo "\nDemo running. Metrics at http://${METRICS_HOSTPORT}/metrics"
echo "Press Ctrl+C to stop."
wait

