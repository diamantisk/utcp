#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_script_runner.sh [ADDR] [SCRIPT] [ARGS] [STDOUT_MODE] [PARAM_MODE] [STDIN_MODE] [TIMEOUT_MS]
#  ADDR defaults to 127.0.0.1:50051
#  STDOUT_MODE: text|bytes|framed (default: text)
#  PARAM_MODE: env|argv|stdin (default: env)
#  STDIN_MODE: binary|ndjson (default: binary)

ADDR="${1:-127.0.0.1:50051}"
SCRIPT_PATH="${2:-scripts/examples/text_out.sh}"
ARG_LINE="${3:-}"
STDOUT_MODE="${4:-text}"
PARAM_MODE="${5:-env}"
STDIN_MODE="${6:-binary}"
TIMEOUT_MS="${7:-5000}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

build_json() {
  if command -v jq >/dev/null 2>&1; then
    local args_json
    if [[ -n "${ARG_LINE}" ]]; then args_json="${ARG_LINE}"; else args_json=""; fi
    jq -n \
      --arg script "${SCRIPT_PATH}" \
      --arg args   "${ARG_LINE}" \
      --arg stdout_mode "${STDOUT_MODE}" \
      --arg param_mode  "${PARAM_MODE}" \
      --arg stdin_mode  "${STDIN_MODE}" \
      --argjson timeout ${TIMEOUT_MS} \
      '{start:{toolName:"script.runner.v1", parameters:{script:$script, args:$args, stdout_mode:$stdout_mode, param_mode:$param_mode, stdin_mode:$stdin_mode}, timeoutMs:$timeout}}'
  else
    # Minimal JSON builder
    printf '{"start":{"toolName":"script.runner.v1","parameters":{"script":"%s","args":"%s","stdout_mode":"%s","param_mode":"%s","stdin_mode":"%s"},"timeoutMs":%s}}' \
      "${SCRIPT_PATH}" "${ARG_LINE}" "${STDOUT_MODE}" "${PARAM_MODE}" "${STDIN_MODE}" "${TIMEOUT_MS}"
  fi
}

JSON=$(build_json)
echo "Invoking script.runner.v1 on ${ADDR} ..."
grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d "${JSON}" \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke

