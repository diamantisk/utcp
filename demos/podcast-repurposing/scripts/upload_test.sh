#!/bin/bash
# Test storage worker upload functionality

set -e

PROJECT_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"

echo "🧪 Testing Storage Worker (storage.v1)"
echo "======================================"
echo ""

# Configuration
GATEWAY="${UTCP_ADDR:-localhost:50051}"
FILENAME="${1:-test_podcast.mp3}"
USER_ID="${USER_ID:-test_user}"
USER_TIER="${USER_TIER:-free}"

echo "Configuration:"
echo "  Gateway: $GATEWAY"
echo "  Filename: $FILENAME"
echo "  User ID: $USER_ID"
echo "  User tier: $USER_TIER"
echo ""

# Test upload intent
echo "📤 Testing upload intent..."

grpcurl -plaintext \
    -import-path "$PROJECT_ROOT/proto" \
    -proto utcp/v1/utcp.proto \
    -d "{
        \"start\": {
            \"tool_name\": \"storage.v1\",
            \"parameters\": {
                \"intent\": \"upload\",
                \"filename\": \"$FILENAME\",
                \"content_type\": \"audio/mpeg\",
                \"user_id\": \"$USER_ID\",
                \"user_tier\": \"$USER_TIER\",
                \"track_upload_progress\": true
            }
        }
    }" \
    $GATEWAY utcp.v1.UtcpServiceV1/Invoke

echo ""
echo "✓ Upload test complete"
