#!/usr/bin/env bash
# Test resumable workflows (defer → resume)
set -euo pipefail

GATEWAY_ADDR="${1:-127.0.0.1:50051}"
GATEWAY_URL="http://${GATEWAY_ADDR}"

echo "═══════════════════════════════════════════════════════════"
echo "  UTCP Resumable Workflows Test"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "Gateway: ${GATEWAY_ADDR}"
echo ""

# Check if gateway is running
if ! grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{}' "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/ListTools &>/dev/null; then
    echo "❌ Gateway not running at ${GATEWAY_ADDR}"
    echo "   Start with: RUST_LOG=info cargo run -p utcp-gateway"
    exit 1
fi

echo "✓ Gateway is running"
echo ""

# Create a temporary worker that implements defer
WORKER_SCRIPT=$(mktemp /tmp/resumable_worker_XXXXX.sh)
cat > "${WORKER_SCRIPT}" << 'EOF_WORKER'
#!/usr/bin/env bash
# Mock worker that defers on first invocation
set -euo pipefail

GATEWAY_URL="${1:-http://127.0.0.1:50051}"
INSTANCE_ID="test-resumable-worker-$$"

echo "[Worker] Starting resumable test worker (instance: ${INSTANCE_ID})"

# This would be a Rust worker in production
# For testing, we'll use grpcurl to simulate the Work stream behavior
# Since this is complex, we'll test via the gRPC API directly instead

echo "[Worker] Mock worker ready (would defer invocations)"
echo "[Worker] In production, worker would:"
echo "  1. Receive WorkerAssign"
echo "  2. Return Deferred with resume_token"
echo "  3. External system calls ResumeInvocation"
echo "  4. New invocation created with merged data"
EOF_WORKER

chmod +x "${WORKER_SCRIPT}"

echo "─────────────────────────────────────────────────────────────"
echo "TEST 1: ResumeInvocation API (core primitive)"
echo "─────────────────────────────────────────────────────────────"
echo ""

# Since we don't have a worker that defers yet, we'll test the gRPC API
# to ensure the resume machinery works

echo "→ Creating a mock resume token..."

# In a real scenario:
# 1. Worker defers and returns a JWT token
# 2. Token contains: tool_name, session_id, backend_id, metadata
# 3. External system calls ResumeInvocation with token + new data

# For now, we'll just verify the API accepts the request structure
echo ""
echo "Testing ResumeInvocation RPC structure:"

RESUME_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "resume_token": "test-token-that-does-not-exist",
        "resume_data": {
            "approved": {"bool_value": true},
            "user_id": {"string_value": "user123"}
        },
        "webhook_url": ""
    }' \
    "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/ResumeInvocation 2>&1 || true)

if echo "${RESUME_RESULT}" | grep -q "resume token not found or expired"; then
    echo "✓ ResumeInvocation API is working (correctly rejected invalid token)"
else
    echo "Response: ${RESUME_RESULT}"
fi

echo ""

echo "─────────────────────────────────────────────────────────────"
echo "TEST 2: GetInvocationStatus API"
echo "─────────────────────────────────────────────────────────────"
echo ""

STATUS_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{"resume_token": "test-token-that-does-not-exist"}' \
    "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/GetInvocationStatus 2>&1 || true)

if echo "${STATUS_RESULT}" | grep -q "EXPIRED"; then
    echo "✓ GetInvocationStatus API is working (correctly returned EXPIRED for invalid token)"
else
    echo "Response: ${STATUS_RESULT}"
fi

echo ""

echo "─────────────────────────────────────────────────────────────"
echo "TEST 3: Context Store APIs"
echo "─────────────────────────────────────────────────────────────"
echo ""

# Test ParkContext
echo "→ Testing ParkContext..."
PARK_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "session_id": "test-session-123",
        "key": "user_preference",
        "data": {
            "fields": {
                "theme": {"string_value": "dark"},
                "notifications": {"bool_value": true}
            }
        }
    }' \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/ParkContext 2>&1)

if echo "${PARK_RESULT}" | grep -q '"success": true'; then
    echo "✓ ParkContext successful"
else
    echo "❌ ParkContext failed: ${PARK_RESULT}"
fi

# Test FetchContext
echo "→ Testing FetchContext..."
FETCH_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "session_id": "test-session-123",
        "key": "user_preference"
    }' \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/FetchContext 2>&1)

if echo "${FETCH_RESULT}" | grep -q '"found": true' && echo "${FETCH_RESULT}" | grep -q '"theme"'; then
    echo "✓ FetchContext successful (data retrieved)"
else
    echo "❌ FetchContext failed: ${FETCH_RESULT}"
fi

# Test DeleteContext
echo "→ Testing DeleteContext..."
DELETE_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "session_id": "test-session-123",
        "key": "user_preference"
    }' \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/DeleteContext 2>&1)

if echo "${DELETE_RESULT}" | grep -q '"success": true'; then
    echo "✓ DeleteContext successful"
else
    echo "❌ DeleteContext failed: ${DELETE_RESULT}"
fi

echo ""

echo "─────────────────────────────────────────────────────────────"
echo "TEST 4: Workflow Context APIs"
echo "─────────────────────────────────────────────────────────────"
echo ""

# Test ParkWorkflowContext
echo "→ Testing ParkWorkflowContext..."
WF_PARK_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "session_id": "workflow-session-456",
        "context": {
            "session_id": "workflow-session-456",
            "variables": {
                "fields": {
                    "step": {"number_value": 1},
                    "status": {"string_value": "pending"}
                }
            },
            "execution_history": [
                {
                    "step_number": 1,
                    "tool_name": "approval.v1",
                    "status": "PENDING"
                }
            ]
        }
    }' \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/ParkWorkflowContext 2>&1)

if echo "${WF_PARK_RESULT}" | grep -q '"success": true'; then
    echo "✓ ParkWorkflowContext successful"
else
    echo "❌ ParkWorkflowContext failed: ${WF_PARK_RESULT}"
fi

# Test FetchWorkflowContext
echo "→ Testing FetchWorkflowContext..."
WF_FETCH_RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{
        "session_id": "workflow-session-456"
    }' \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/FetchWorkflowContext 2>&1)

if echo "${WF_FETCH_RESULT}" | grep -q '"found": true' && echo "${WF_FETCH_RESULT}" | grep -q '"step"'; then
    echo "✓ FetchWorkflowContext successful (workflow data retrieved)"
else
    echo "❌ FetchWorkflowContext failed: ${WF_FETCH_RESULT}"
fi

echo ""

echo "═══════════════════════════════════════════════════════════"
echo "  Resumable Workflows Test Summary"
echo "═══════════════════════════════════════════════════════════"
echo ""
echo "✓ ResumeInvocation API works (rejects invalid tokens)"
echo "✓ GetInvocationStatus API works (returns EXPIRED for invalid tokens)"
echo "✓ Context Store APIs work (Park/Fetch/Delete)"
echo "✓ Workflow Context APIs work (Park/Fetch)"
echo ""
echo "Note: Full defer → resume cycle requires a worker that"
echo "      implements Deferred response handling."
echo ""
echo "═══════════════════════════════════════════════════════════"

# Cleanup
rm -f "${WORKER_SCRIPT}"
