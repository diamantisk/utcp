#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/run_mcp_wrapper.sh [GATEWAY_URL] [MCP_COMMAND] [MCP_ARGS]
#  GATEWAY_URL defaults to http://127.0.0.1:50051 (workers require http:// scheme)
#  MCP_COMMAND defaults to npx
#  MCP_ARGS defaults to -y,@modelcontextprotocol/server-everything

GATEWAY_URL="${1:-http://127.0.0.1:50051}"
MCP_COMMAND="${2:-npx}"
MCP_ARGS="${3:--y,@modelcontextprotocol/server-everything}"

export RUST_LOG="${RUST_LOG:-info}"

echo "Starting MCP wrapper against ${GATEWAY_URL} ..."
echo "MCP: ${MCP_COMMAND} ${MCP_ARGS}"

UTCP_ADDR="${GATEWAY_URL}" \
MCP_COMMAND="${MCP_COMMAND}" \
MCP_ARGS="${MCP_ARGS}" \
cargo run -p mcp-wrapper --bin utcp_mcp_wrapper

