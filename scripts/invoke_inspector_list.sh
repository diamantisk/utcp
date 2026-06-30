#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/invoke_inspector_list.sh [ADDR]
#  List tools via inspector.v1

ADDR="${1:-127.0.0.1:50051}"

command -v grpcurl >/dev/null 2>&1 || { echo "grpcurl not found; install it first"; exit 1; }

JSON='{"start":{"toolName":"inspector.v1","parameters":{"mode":"list"}}}'

echo "Invoking inspector.v1 (mode=list) on ${ADDR} ..."
grpcurl -plaintext \
  -import-path proto -proto utcp/v1/utcp.proto \
  -d "${JSON}" \
  "${ADDR}" utcp.v1.UTCPServiceV1/Invoke

