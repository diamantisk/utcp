#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_mcp_function.sh [ADDR] [TOOL] [NAME] [ARGS_JSON] [PRIORITY] [TIMEOUT_MS]
# Example:
# scripts/invoke_mcp_function.sh 127.0.0.1:50051 mcp_context7 search '{"query":"serde"}' 10 20000

ADDR="${1:-127.0.0.1:50051}"
TOOL="${2:-mcp_local}"
NAME="${3:-echo}"
ARGS_JSON="${4:-{}}"
PRIORITY="${5:-10}"
TIMEOUT_MS="${6:-15000}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

# Build JSON safely. If jq exists, validate ARGS_JSON; otherwise trust string.
if command -v jq >/dev/null 2>&1; then
  if ! echo "$ARGS_JSON" | jq -e . >/dev/null 2>&1; then
    echo "Invalid ARGS_JSON; must be valid JSON object" >&2
    exit 1
  fi
JSON=$(jq -n --arg tool "$TOOL" --arg name "$NAME" --argjson args "$ARGS_JSON" \
    '{start:{toolName:$tool, parameters:{name:$name, args:$args}}}')
else
  # Minimal escape for tool/name; args assumed JSON object
  esc() { local s="$1"; s=${s//\\/\\\\}; s=${s//\"/\\\"}; printf '%s' "$s"; }
  T=$(esc "$TOOL"); N=$(esc "$NAME")
  JSON=$(printf '{"start":{"toolName":"%s","parameters":{"name":"%s","args":%s}}}' "$T" "$N" "$ARGS_JSON")
fi

echo "Invoking ${TOOL}:${NAME} on ${ADDR} ..."
printf '%s' "${JSON}" | grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d @ \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke
