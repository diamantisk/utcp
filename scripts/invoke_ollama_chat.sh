#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_ollama_chat.sh [ADDR] [TOOL_NAME] [PROMPT]
#  ADDR defaults to 127.0.0.1:50051
#  TOOL_NAME defaults to 'ollama.chat.llama3.1-8b.v1'

ADDR="${1:-127.0.0.1:50051}"
TOOL="${2:-ollama.chat.llama3.1-8b.v1}"
PROMPT="${3:-Hello from UTCP Ollama tool!}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

JSON=$(jq -n --arg tool "$TOOL" --arg p "$PROMPT" '{start:{toolName:$tool, parameters:{prompt:$p}, timeoutMs:10000}}' 2>/dev/null || echo "{\"start\":{\"toolName\":\"$TOOL\",\"parameters\":{\"prompt\":\"$PROMPT\"},\"timeoutMs\":10000}}")

echo "Invoking ${TOOL} on ${ADDR} ..."
grpcurl -plaintext -d "${JSON}" -import-path proto -proto utcp/v1/utcp.proto "${ADDR}" utcp.v1.UTCPServiceV1/Invoke

