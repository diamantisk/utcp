#!/bin/bash
# Test UTCP Docker infrastructure

set -e

cd "$(dirname "$0")/.."

echo "🧪 Testing UTCP Infrastructure..."
echo ""

# Check if grpcurl is installed
if ! command -v grpcurl &> /dev/null; then
    echo "❌ grpcurl is not installed. Install it with:"
    echo "   brew install grpcurl"
    echo "   or: go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest"
    exit 1
fi

# Test 1: Gateway health (gRPC reflection)
echo "1️⃣  Testing gateway health..."
if grpcurl -plaintext localhost:50051 list > /dev/null 2>&1; then
    echo "   ✅ Gateway is responding"
else
    echo "   ❌ Gateway is not responding"
    exit 1
fi

# Test 2: List tools
echo ""
echo "2️⃣  Listing available tools..."
TOOLS=$(grpcurl -plaintext -d '{"max_results": 20}' \
    localhost:50051 utcp.v1.UtcpServiceV1/ListTools 2>/dev/null | \
    jq -r '.results[].tool.name' || echo "")

if [ -z "$TOOLS" ]; then
    echo "   ⚠️  No tools registered yet (workers may still be starting)"
else
    echo "   ✅ Found tools:"
    echo "$TOOLS" | sed 's/^/      - /'
fi

# Test 3: Echo tool invocation
echo ""
echo "3️⃣  Testing echo tool invocation..."
ECHO_RESULT=$(grpcurl -plaintext -d '{
  "start": {
    "tool_name": "echo.v1",
    "parameters": {
      "text": {"string_value": "Hello UTCP!"}
    }
  }
}' localhost:50051 utcp.v1.UtcpServiceV1/Invoke 2>&1 | \
  grep -o '"text".*"Hello UTCP!"' || echo "")

if [ -n "$ECHO_RESULT" ]; then
    echo "   ✅ Echo tool works correctly"
else
    echo "   ⚠️  Echo tool not responding (may still be registering)"
fi

# Test 4: Prometheus metrics
echo ""
echo "4️⃣  Testing Prometheus metrics..."
METRICS=$(curl -s http://localhost:9090/metrics 2>/dev/null | grep "^utcp_" || echo "")

if [ -n "$METRICS" ]; then
    echo "   ✅ Metrics are being collected"
    QUEUE_DEPTH=$(echo "$METRICS" | grep "utcp_queue_depth" | head -1)
    WORKER_COUNT=$(echo "$METRICS" | grep "utcp_worker_count" | head -1)
    [ -n "$QUEUE_DEPTH" ] && echo "      $QUEUE_DEPTH"
    [ -n "$WORKER_COUNT" ] && echo "      $WORKER_COUNT"
else
    echo "   ❌ No metrics found"
fi

# Test 5: Orchestrator health
echo ""
echo "5️⃣  Testing orchestrator health..."
if grpcurl -plaintext localhost:50052 list > /dev/null 2>&1; then
    echo "   ✅ Orchestrator is responding"
else
    echo "   ⚠️  Orchestrator is not responding"
fi

echo ""
echo "📊 Summary:"
echo ""
docker-compose ps

echo ""
echo "✅ Testing complete!"
echo ""
echo "💡 Full tool details:"
echo "   grpcurl -plaintext -d '{\"max_results\": 20}' \\"
echo "     localhost:50051 utcp.v1.UtcpServiceV1/ListTools | jq"
echo ""
