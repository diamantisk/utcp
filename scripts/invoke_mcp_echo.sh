#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_mcp_echo.sh [ADDR] [TOOL] [MESSAGE] [PRIORITY] [TIMEOUT_MS]
#  ADDR defaults to 127.0.0.1:50051 (gateway listen address)
#  TOOL defaults to mcp_local (child mode) or pass e.g. mcp_context7 for remote
#  MESSAGE defaults to "hello from mcp"; PRIORITY=10; TIMEOUT_MS=15000

ADDR="${1:-127.0.0.1:50051}"
TOOL="${2:-mcp_local}"
MESSAGE="${3:-hello from mcp}"
PRIORITY="${4:-10}"
TIMEOUT_MS="${5:-15000}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

if command -v jq >/dev/null 2>&1; then
  JSON=$(jq -n --arg tool "$TOOL" --arg message "$MESSAGE" --argjson priority "$PRIORITY" --argjson timeout "$TIMEOUT_MS" \
    '{start:{toolName:$tool, parameters:{name:"echo", args:{message:$message}}, priority:$priority, timeoutMs:$timeout}}')
else
  # Pure-bash JSON builder (macOS bash 3.2 compatible)
  [[ "$PRIORITY" =~ ^[0-9]+$ ]] || PRIORITY=10
  [[ "$TIMEOUT_MS" =~ ^[0-9]+$ ]] || TIMEOUT_MS=15000
  json_escape() {
    local s="$1"
    s=${s//\\/\\\\}
    s=${s//\"/\\\"}
    s=${s//$'\n'/\\n}
    s=${s//$'\t'/\\t}
    s=${s//$'\r'/}
    printf '%s' "$s"
  }
  ESC_TOOL=$(json_escape "$TOOL")
  ESC_MSG=$(json_escape "$MESSAGE")
  JSON=$(printf '{"start":{"toolName":"%s","parameters":{"name":"echo","args":{"message":"%s"}},"priority":%s,"timeoutMs":%s}}' "$ESC_TOOL" "$ESC_MSG" "$PRIORITY" "$TIMEOUT_MS")
fi

echo "Invoking echo via ${TOOL} on ${ADDR} ..."
grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d "${JSON}" \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke
