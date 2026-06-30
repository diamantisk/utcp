#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_echo.sh [ADDR] [TEXT] [TIMES] [PRIORITY]
#  ADDR defaults to 127.0.0.1:50051 (gateway listen address)
#  Requires grpcurl installed and proto files available under ./proto

ADDR="${1:-127.0.0.1:50051}"
TEXT="${2:-hello}"
TIMES="${3:-1}"
PRIORITY="${4:-10}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

if command -v jq >/dev/null 2>&1; then
  JSON=$(jq -n --arg text "$TEXT" --argjson times "$TIMES" --argjson priority "$PRIORITY" \
    '{start:{toolName:"echo.v1", parameters:{text:$text, times:$times}, priority:$priority}}')
else
  # Pure-bash JSON builder (macOS bash 3.2 compatible)
  # Sanitize numeric fields
  [[ "$TIMES" =~ ^[0-9]+$ ]] || TIMES=1
  [[ "$PRIORITY" =~ ^[0-9]+$ ]] || PRIORITY=10
  # Minimal JSON string escaping for TEXT
  json_escape() {
    local s="$1"
    s=${s//\\/\\\\}
    s=${s//\"/\\\"}
    s=${s//$'\n'/\\n}
    s=${s//$'\t'/\\t}
    s=${s//$'\r'/}
    printf '%s' "$s"
  }
  ESC_TEXT=$(json_escape "$TEXT")
  JSON=$(printf '{"start":{"toolName":"echo.v1","parameters":{"text":"%s","times":%s},"priority":%s}}' "$ESC_TEXT" "$TIMES" "$PRIORITY")
fi

echo "Invoking echo.v1 on ${ADDR} ..."
grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d "${JSON}" \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke
