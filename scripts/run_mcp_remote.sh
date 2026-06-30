#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/run_mcp_remote.sh [GATEWAY_URL] [MCP_URL] [API_KEY] [API_URL] [MODE]
# MODE defaults to http (streamable HTTP). Use ws only if server supports it.
# Example:
# scripts/run_mcp_remote.sh http://127.0.0.1:50051 https://mcp.context7.com/mcp '' https://context7.com/api/v1 http

GATEWAY_URL="${1:-http://127.0.0.1:50051}"
REMOTE_URL="${2:-https://mcp.context7.com/mcp}"
API_KEY="${3:-}"
API_URL="${4:-}"
MODE="${5:-http}"

if [[ -z "${API_KEY}" ]]; then
  echo "API key required as 3rd argument" >&2
  exit 1
fi

export RUST_LOG="${RUST_LOG:-info}"

echo "Starting MCP wrapper (remote ${MODE}) against ${REMOTE_URL} ..."
UTCP_ADDR="${GATEWAY_URL}" \
MCP_MODE="${MODE}" \
MCP_URL="${REMOTE_URL}" \
MCP_API_KEY="${API_KEY}" \
MCP_EXTRA_HEADER_X_API_URL="${API_URL}" \
cargo run -p mcp-wrapper --bin utcp_mcp_wrapper
