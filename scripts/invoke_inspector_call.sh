#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_inspector_call.sh [ADDR] [TOOL] [TEXT] [PRIORITY]
#  Call another tool via inspector.v1 (mode=call)

ADDR="${1:-127.0.0.1:50051}"
TOOL="${2:-echo.v1}"
TEXT="${3:-hello from inspector}"
PRIORITY="${4:-5}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

if command -v jq >/dev/null 2>&1; then
  JSON=$(jq -n --arg tool "$TOOL" --arg text "$TEXT" --argjson priority "$PRIORITY" \
    '{start:{toolName:"inspector.v1", parameters:{mode:"call", tool:$tool, text:$text, priority:$priority}}}')
else
  # Pure-bash JSON builder (macOS bash 3.2 compatible)
  [[ "$PRIORITY" =~ ^[0-9]+$ ]] || PRIORITY=5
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
  ESC_TEXT=$(json_escape "$TEXT")
  JSON=$(printf '{"start":{"toolName":"inspector.v1","parameters":{"mode":"call","tool":"%s","text":"%s","priority":%s}}}' "$ESC_TOOL" "$ESC_TEXT" "$PRIORITY")
fi

echo "Inspector calling ${TOOL} on ${ADDR} ..."
grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d "${JSON}" \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke
