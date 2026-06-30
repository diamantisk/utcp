#!/usr/bin/env bash
set -euo pipefail

# Smoke test for tool-script-runner against a local UTCP gateway.
# Requires: gateway running, grpcurl installed.

GATEWAY="${GATEWAY:-127.0.0.1:50061}"
RUNNER_SLOTS="${RUNNER_SLOTS:-1}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found"; exit 1; }

echo "Checking gateway at ${GATEWAY} ..."
if ! grpcurl -plaintext ${GATEWAY} list utcp.v1.UTCPServiceV1 >/dev/null 2>&1; then
  echo "Gateway not reachable at ${GATEWAY}. Start utcp-gateway first."; exit 1;
fi

echo "Starting script runner (bash + examples) ..."
UTCP_ADDR="http://${GATEWAY}" SCRIPT_RUNNER_CONCURRENCY=${RUNNER_SLOTS} \
  SCRIPT_RUNNER_CMD="/bin/bash" SCRIPT_RUNNER_ARGS="{{script}} {{args}}" \
  cargo run -p tool-script-runner &
PID=$!
sleep 1

echo "→ Test 1: text stdout mode"
REQ='{"start":{"toolName":"script.runner.v1","parameters":{"script":"scripts/examples/text_out.sh","stdout_mode":"text"},"timeoutMs":5000}}'
grpcurl -plaintext -d "${REQ}" -import-path proto -proto utcp/v1/utcp.proto ${GATEWAY} utcp.v1.UTCPServiceV1/Invoke || true

echo "→ Test 2: framed mode"
REQ='{"start":{"toolName":"script.runner.v1","parameters":{"script":"scripts/examples/framed_out.sh","stdout_mode":"framed"},"timeoutMs":5000}}'
grpcurl -plaintext -d "${REQ}" -import-path proto -proto utcp/v1/utcp.proto ${GATEWAY} utcp.v1.UTCPServiceV1/Invoke || true

# Test 3: stdin ndjson priming
echo "→ Test 3: stdin ndjson priming"
REQ='{"start":{"toolName":"script.runner.v1","parameters":{"script":"scripts/examples/stdin_firstline.sh","stdout_mode":"text","param_mode":"stdin","stdin_mode":"ndjson"},"timeoutMs":5000}}'
grpcurl -plaintext -d "${REQ}" -import-path proto -proto utcp/v1/utcp.proto ${GATEWAY} utcp.v1.UTCPServiceV1/Invoke || true

echo "Stopping runner..."
kill ${PID} 2>/dev/null || true

echo "Done."
