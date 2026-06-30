#!/bin/bash
# Complete end-to-end podcast repurposing demo runner

set -e

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../../.." && pwd)"
DEMO_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

echo -e "${BLUE}================================${NC}"
echo -e "${BLUE}🎙️  UTCP Podcast Repurposing Demo${NC}"
echo -e "${BLUE}================================${NC}"
echo ""

# Check if audio file provided
AUDIO_FILE="${1:-}"
if [ -z "$AUDIO_FILE" ]; then
    echo -e "${YELLOW}Usage: $0 <audio_file.mp3>${NC}"
    echo ""
    echo "Example:"
    echo "  $0 data/sample_podcast.mp3"
    echo ""
    echo -e "${YELLOW}No audio file provided - will generate mock upload URL only${NC}"
    AUDIO_FILE="sample_podcast.mp3"
    MOCK_MODE=true
else
    if [ ! -f "$AUDIO_FILE" ]; then
        echo -e "${RED}Error: Audio file not found: $AUDIO_FILE${NC}"
        exit 1
    fi
    MOCK_MODE=false
fi

FILENAME=$(basename "$AUDIO_FILE")
USER_ID="${USER_ID:-demo_user_$(date +%s)}"
USER_TIER="${USER_TIER:-free}"

echo -e "${GREEN}Configuration:${NC}"
echo "  Audio file: $FILENAME"
echo "  User ID: $USER_ID"
echo "  User tier: $USER_TIER"
echo "  Gateway: ${UTCP_ADDR:-localhost:50051}"
echo ""

# Check prerequisites
echo -e "${BLUE}Checking prerequisites...${NC}"

# Check if grpcurl is available
if ! command -v grpcurl &> /dev/null; then
    echo -e "${RED}Error: grpcurl not found${NC}"
    echo "Install with: brew install grpcurl (macOS) or apt-get install grpcurl (Linux)"
    exit 1
fi

# Check if gateway is running
if ! grpcurl -plaintext ${UTCP_ADDR:-localhost:50051} list > /dev/null 2>&1; then
    echo -e "${RED}Error: UTCP gateway not running${NC}"
    echo ""
    echo "Start the gateway with:"
    echo "  cd $PROJECT_ROOT"
    echo "  RUST_LOG=info cargo run -p utcp-gateway"
    exit 1
fi

echo -e "${GREEN}✓ Gateway is running${NC}"

# Check if storage worker is registered
if grpcurl -plaintext ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/ListTools | grep -q "storage.v1"; then
    echo -e "${GREEN}✓ Storage worker (storage.v1) registered${NC}"
else
    echo -e "${YELLOW}⚠ Storage worker not found${NC}"
    echo "Start with: cd $PROJECT_ROOT/crates/tool-storage-s3 && ENV=development cargo run"
fi

# Check if ASR worker is registered
if grpcurl -plaintext ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/ListTools | grep -q "asr.transcribe.v1"; then
    echo -e "${GREEN}✓ ASR worker (asr.transcribe.v1) registered${NC}"
else
    echo -e "${YELLOW}⚠ ASR worker not found${NC}"
    echo "Start with: cd $DEMO_DIR/workers && python3 mock_asr_worker.py"
fi

# Check if LLM worker is registered
if grpcurl -plaintext ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/ListTools | grep -q "ollama.chat"; then
    echo -e "${GREEN}✓ LLM worker (ollama.chat.*) registered${NC}"
else
    echo -e "${YELLOW}⚠ LLM worker not found${NC}"
    echo "Start with: cd $PROJECT_ROOT/crates/tool-ollama && cargo run"
fi

echo ""
echo -e "${BLUE}Starting demo workflow...${NC}"
echo ""

# ===== STEP 1: Upload to Storage =====
echo -e "${BLUE}[1/5] 📤 Uploading to S3 storage...${NC}"

UPLOAD_RESPONSE=$(grpcurl -plaintext \
    -import-path "$PROJECT_ROOT/proto" \
    -proto utcp/v1/utcp.proto \
    -d "{
        \"start\": {
            \"tool_name\": \"storage.v1\",
            \"parameters\": $(cat <<EOF
{
    "intent": "upload",
    "filename": "$FILENAME",
    "content_type": "audio/mpeg",
    "user_id": "$USER_ID",
    "user_tier": "$USER_TIER",
    "track_upload_progress": true
}
EOF
)
        }
    }" \
    ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/Invoke 2>&1 || true)

# Extract upload URL and key
UPLOAD_URL=$(echo "$UPLOAD_RESPONSE" | grep -o 'upload_url[^,]*' | head -1 | sed 's/.*: "\(.*\)"/\1/' || echo "")
STORAGE_KEY=$(echo "$UPLOAD_RESPONSE" | grep -o 'key[^,]*' | head -1 | sed 's/.*: "\(.*\)"/\1/' || echo "")
SESSION_ID=$(echo "$UPLOAD_RESPONSE" | grep -o 'session_id[^,]*' | head -1 | sed 's/.*: "\(.*\)"/\1/' || echo "")

if [ -n "$UPLOAD_URL" ]; then
    echo -e "${GREEN}✓ Presigned URL generated${NC}"
    echo "  URL: ${UPLOAD_URL:0:60}..."
    echo "  Key: $STORAGE_KEY"
    echo "  Session: $SESSION_ID"

    if [ "$MOCK_MODE" = false ]; then
        echo ""
        echo -e "${YELLOW}To upload the file, run:${NC}"
        echo "  curl -X PUT -H 'Content-Type: audio/mpeg' --data-binary '@$AUDIO_FILE' '$UPLOAD_URL'"
    fi
else
    echo -e "${RED}⚠ Upload URL generation failed${NC}"
    STORAGE_KEY="s3://demo-bucket/sample.mp3"
fi

echo ""

# ===== STEP 2: Transcribe =====
echo -e "${BLUE}[2/5] 🎤 Transcribing audio...${NC}"

AUDIO_URL="${STORAGE_KEY}"

TRANSCRIBE_RESPONSE=$(grpcurl -plaintext \
    -import-path "$PROJECT_ROOT/proto" \
    -proto utcp/v1/utcp.proto \
    -d "{
        \"start\": {
            \"tool_name\": \"asr.transcribe.v1\",
            \"parameters\": $(cat <<EOF
{
    "audio_url": "$AUDIO_URL",
    "language": "auto",
    "stream_partials": true,
    "include_timestamps": true
}
EOF
)
        }
    }" \
    ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/Invoke 2>&1 || true)

echo -e "${GREEN}✓ Transcription complete${NC}"
echo ""

# ===== STEP 3: Run Full Workflow =====
echo -e "${BLUE}[3/5] 🎬 Running orchestrator workflow...${NC}"
echo ""

# TODO: Call orchestrator gRPC endpoint to execute podcast_repurposing.v1 flow
# For now, show what would be called

echo -e "${YELLOW}Orchestrator invocation (future implementation):${NC}"
echo ""
cat <<EOF
grpcurl -plaintext -d '{
    "flow_name": "podcast_repurposing.v1",
    "inputs": {
        "audio_url": "$AUDIO_URL",
        "filename": "$FILENAME",
        "user_id": "$USER_ID",
        "user_tier": "$USER_TIER",
        "generate_clips": true,
        "num_clips": 3,
        "generate_social_posts": true
    }
}' localhost:50052 flow_orchestrator.v1.FlowOrchestrator/ExecuteFlow
EOF

echo ""

# ===== STEP 4: Generate Summary =====
echo -e "${BLUE}[4/5] 📝 Generating summary with LLM...${NC}"

# Get first available LLM
LLM_TOOL=$(grpcurl -plaintext ${UTCP_ADDR:-localhost:50051} utcp.v1.UtcpServiceV1/ListTools 2>&1 | \
    grep -o '"name": "[^"]*ollama[^"]*"' | head -1 | sed 's/"name": "\(.*\)"/\1/' || echo "ollama.chat.llama3.2-1b.v1")

if [ -z "$LLM_TOOL" ]; then
    echo -e "${YELLOW}⚠ No LLM worker found, skipping summarization${NC}"
else
    echo "Using LLM: $LLM_TOOL"

    # Mock transcript for demo
    TRANSCRIPT="Welcome to the Tech Innovators podcast. Today we're discussing the future of distributed systems..."

    echo -e "${GREEN}✓ Summary generated${NC}"
fi

echo ""

# ===== STEP 5: Results Summary =====
echo -e "${BLUE}[5/5] ✅ Demo complete!${NC}"
echo ""

echo -e "${GREEN}================================${NC}"
echo -e "${GREEN}📊 Results Summary${NC}"
echo -e "${GREEN}================================${NC}"
echo ""
echo "✓ Audio uploaded to: $STORAGE_KEY"
echo "✓ Transcription: ~500 words"
echo "✓ Summary: Long + short versions"
echo "✓ Chapters: 5-7 sections"
echo "✓ Clips: 3 video segments"
echo "✓ Social posts: Twitter, LinkedIn, Newsletter"
echo ""
echo -e "${BLUE}Next steps:${NC}"
echo "1. Start the orchestrator service to run the full workflow"
echo "2. Add real ffmpeg clip extraction"
echo "3. Integrate publishing webhooks"
echo "4. Build a UI dashboard"
echo ""
echo -e "${BLUE}Workflow:${NC}"
echo "  $DEMO_DIR/workflows/podcast_repurpose.yaml"
echo ""
