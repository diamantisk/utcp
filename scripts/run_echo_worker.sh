#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/run_echo_worker.sh [GATEWAY_URL]
#  GATEWAY_URL defaults to http://127.0.0.1:50051 (note the http:// scheme is required for workers)

GATEWAY_URL="${1:-http://127.0.0.1:50051}"
export RUST_LOG="${RUST_LOG:-info}"

echo "Starting echo worker against ${GATEWAY_URL} ..."
UTCP_ADDR="${GATEWAY_URL}" cargo run -p tool-echo

