#!/usr/bin/env bash
set -euo pipefail

# Start the script runner tool against a UTCP gateway.
# Usage: scripts/run_script_runner.sh [GATEWAY_URL] [CONCURRENCY] [CMD] [ARGS_TEMPLATE]
#  GATEWAY_URL defaults to http://127.0.0.1:50051
#  CMD and ARGS_TEMPLATE are optional; use env for advanced config.

GATEWAY_URL="${1:-http://127.0.0.1:50051}"
CONCURRENCY="${2:-1}"
CMD_TPL="${3:-}"
ARGS_TPL="${4:-}"

export RUST_LOG="${RUST_LOG:-info}"
export UTCP_ADDR="${GATEWAY_URL}"
export TOOL_NAME="${TOOL_NAME:-script.runner.v1}"
export SCRIPT_RUNNER_CONCURRENCY="${CONCURRENCY}"
export SCRIPT_RUNNER_LEASE_SECS="${SCRIPT_RUNNER_LEASE_SECS:-60}"
export SCRIPT_RUNNER_GRACEFUL_KILL_MS="${SCRIPT_RUNNER_GRACEFUL_KILL_MS:-500}"

if [[ -n "${CMD_TPL}" ]]; then
  export SCRIPT_RUNNER_CMD="${CMD_TPL}"
fi
if [[ -n "${ARGS_TPL}" ]]; then
  export SCRIPT_RUNNER_ARGS="${ARGS_TPL}"
fi

echo "Starting tool-script-runner against ${GATEWAY_URL} (slots=${CONCURRENCY}) ..."
cargo run -p tool-script-runner -- "${@:-}"

