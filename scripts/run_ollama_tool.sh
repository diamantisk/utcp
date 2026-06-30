#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/run_ollama_tool.sh [--update] [OLLAMA_URL] [MODELS_FILE]
#  Default OLLAMA_URL=http://127.0.0.1:11434
#  Default MODELS_FILE=./ollama_models.json

UPDATE=0
if [[ "${1:-}" == "--update" ]]; then UPDATE=1; shift; fi
OLLAMA_URL="${1:-http://127.0.0.1:11434}"
MODELS_FILE="${2:-./ollama_models.json}"

export OLLAMA_URL
export OLLAMA_MODELS_FILE="${MODELS_FILE}"
export OLLAMA_NAMESPACE="${OLLAMA_NAMESPACE:-ollama}"
export RUST_LOG="${RUST_LOG:-info}"

if [[ ${UPDATE} -eq 1 ]]; then
  echo "Updating config from Ollama at ${OLLAMA_URL} ..."
  cargo run -p tool-ollama -- --update-config --ollama-url "${OLLAMA_URL}" --ollama-models-file "${MODELS_FILE}" --ollama-namespace "${OLLAMA_NAMESPACE}"
  exit 0
fi

echo "Starting tool-ollama with config ${MODELS_FILE} ..."
cargo run -p tool-ollama

