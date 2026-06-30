#!/bin/bash
# List all registered UTCP tools

set -e

PROJECT_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"

echo "🔍 Listing registered UTCP tools"
echo "================================="
echo ""

GATEWAY="${UTCP_ADDR:-localhost:50051}"

grpcurl -plaintext \
    -import-path "$PROJECT_ROOT/proto" \
    -proto utcp/v1/utcp.proto \
    -d '{}' \
    $GATEWAY utcp.v1.UtcpServiceV1/ListTools | \
    grep -E '"name"|"description"|"tags"' | \
    sed 's/^  //' || echo "No tools registered"

echo ""
echo "For full details, run:"
echo "  grpcurl -plaintext $GATEWAY utcp.v1.UtcpServiceV1/ListTools"
