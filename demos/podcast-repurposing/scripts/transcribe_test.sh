#!/bin/bash
# Test ASR worker transcription functionality

set -e

PROJECT_ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"

echo "🧪 Testing ASR Worker (asr.transcribe.v1)"
echo "=========================================="
echo ""

# Configuration
GATEWAY="${UTCP_ADDR:-localhost:50051}"
AUDIO_URL="${1:-s3://demo-bucket/sample_podcast.mp3}"

echo "Configuration:"
echo "  Gateway: $GATEWAY"
echo "  Audio URL: $AUDIO_URL"
echo ""

# Test transcription
echo "🎤 Testing transcription..."

grpcurl -plaintext \
    -import-path "$PROJECT_ROOT/proto" \
    -proto utcp/v1/utcp.proto \
    -d "{
        \"start\": {
            \"tool_name\": \"asr.transcribe.v1\",
            \"parameters\": {
                \"audio_url\": \"$AUDIO_URL\",
                \"language\": \"auto\",
                \"stream_partials\": true,
                \"include_timestamps\": true
            }
        }
    }" \
    $GATEWAY utcp.v1.UtcpServiceV1/Invoke

echo ""
echo "✓ Transcription test complete"
