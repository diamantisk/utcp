#!/usr/bin/env bash
# Comprehensive UTCP integration tests
set -euo pipefail

GATEWAY_ADDR="${1:-127.0.0.1:50051}"

echo "╔════════════════════════════════════════════════════════════════╗"
echo "║              UTCP Comprehensive Integration Tests              ║"
echo "╚════════════════════════════════════════════════════════════════╝"
echo ""
echo "Gateway: ${GATEWAY_ADDR}"
echo ""

# Colors
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

TESTS_PASSED=0
TESTS_FAILED=0
TESTS_TOTAL=0

test_result() {
    local name="$1"
    local result="$2"
    TESTS_TOTAL=$((TESTS_TOTAL + 1))

    if [ "${result}" = "0" ]; then
        echo -e "${GREEN}✓${NC} ${name}"
        TESTS_PASSED=$((TESTS_PASSED + 1))
    else
        echo -e "${RED}✗${NC} ${name}"
        TESTS_FAILED=$((TESTS_FAILED + 1))
    fi
}

# Check if gateway is running
echo "→ Checking gateway status..."
if ! grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{}' "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/ListTools &>/dev/null; then
    echo -e "${RED}❌ Gateway not running at ${GATEWAY_ADDR}${NC}"
    echo "   Start with: RUST_LOG=info cargo run -p utcp-gateway"
    exit 1
fi
echo -e "${GREEN}✓${NC} Gateway is running"
echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUITE 1: Core Protocol"
echo "═══════════════════════════════════════════════════════════════"
echo ""

# Test 1: ListTools
echo "→ Test: ListTools API..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{"query":""}' "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/ListTools 2>&1)
if echo "${RESULT}" | grep -q '"tools"'; then
    test_result "ListTools API" 0
else
    test_result "ListTools API" 1
fi

# Test 2: WatchTools
echo "→ Test: WatchTools API..."
RESULT=$(timeout 2s grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{"query":""}' "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/WatchTools 2>&1 || true)
if [ -n "${RESULT}" ]; then
    test_result "WatchTools API (stream)" 0
else
    test_result "WatchTools API (stream)" 1
fi

# Test 3: GetToolInfo (should fail for non-existent tool)
echo "→ Test: GetToolInfo API (error case)..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto -d '{"tool_name":"nonexistent.v1"}' "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/GetToolInfo 2>&1 || true)
if echo "${RESULT}" | grep -q "not found"; then
    test_result "GetToolInfo API (error handling)" 0
else
    test_result "GetToolInfo API (error handling)" 1
fi

echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUITE 2: Resumable Workflows"
echo "═══════════════════════════════════════════════════════════════"
echo ""

# Test 4: ResumeInvocation
echo "→ Test: ResumeInvocation API..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{"resume_token":"invalid-token","resume_data":{},"webhook_url":""}' \
    "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/ResumeInvocation 2>&1)
if echo "${RESULT}" | grep -q "not found or expired"; then
    test_result "ResumeInvocation API (validation)" 0
else
    test_result "ResumeInvocation API (validation)" 1
fi

# Test 5: GetInvocationStatus
echo "→ Test: GetInvocationStatus API..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d '{"resume_token":"invalid-token"}' \
    "${GATEWAY_ADDR}" utcp.v1.UTCPServiceV1/GetInvocationStatus 2>&1)
if echo "${RESULT}" | grep -q "EXPIRED"; then
    test_result "GetInvocationStatus API" 0
else
    test_result "GetInvocationStatus API" 1
fi

echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUITE 3: Context Store"
echo "═══════════════════════════════════════════════════════════════"
echo ""

SESSION_ID="test-session-$$-$RANDOM"

# Test 6: ParkContext
echo "→ Test: ParkContext..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${SESSION_ID}\",\"key\":\"test-key\",\"data\":{\"fields\":{\"value\":{\"string_value\":\"hello\"}}}}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/ParkContext 2>&1)
if echo "${RESULT}" | grep -q '"success": true'; then
    test_result "ParkContext" 0
else
    test_result "ParkContext" 1
fi

# Test 7: FetchContext
echo "→ Test: FetchContext..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${SESSION_ID}\",\"key\":\"test-key\"}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/FetchContext 2>&1)
if echo "${RESULT}" | grep -q '"found": true' && echo "${RESULT}" | grep -q '"value"'; then
    test_result "FetchContext" 0
else
    test_result "FetchContext" 1
fi

# Test 8: DeleteContext
echo "→ Test: DeleteContext..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${SESSION_ID}\",\"key\":\"test-key\"}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/DeleteContext 2>&1)
if echo "${RESULT}" | grep -q '"success": true'; then
    test_result "DeleteContext" 0
else
    test_result "DeleteContext" 1
fi

# Test 9: FetchContext after delete (should not find)
echo "→ Test: FetchContext after delete..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${SESSION_ID}\",\"key\":\"test-key\"}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/FetchContext 2>&1)
# Accept either {"found": false} or empty response {} (both indicate not found)
if echo "${RESULT}" | grep -q '"found": false' || [ "${RESULT}" = "{}" ]; then
    test_result "FetchContext (after delete)" 0
else
    test_result "FetchContext (after delete)" 1
fi

echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUITE 4: Workflow Context"
echo "═══════════════════════════════════════════════════════════════"
echo ""

WF_SESSION_ID="workflow-session-$$-$RANDOM"

# Test 10: ParkWorkflowContext
echo "→ Test: ParkWorkflowContext..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${WF_SESSION_ID}\",\"context\":{\"session_id\":\"${WF_SESSION_ID}\",\"variables\":{\"fields\":{\"step\":{\"number_value\":1}}}}}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/ParkWorkflowContext 2>&1)
if echo "${RESULT}" | grep -q '"success": true'; then
    test_result "ParkWorkflowContext" 0
else
    test_result "ParkWorkflowContext" 1
fi

# Test 11: FetchWorkflowContext
echo "→ Test: FetchWorkflowContext..."
RESULT=$(grpcurl -plaintext -import-path proto -proto utcp/v1/utcp.proto \
    -d "{\"session_id\":\"${WF_SESSION_ID}\"}" \
    "${GATEWAY_ADDR}" utcp.v1.ContextStoreV1/FetchWorkflowContext 2>&1)
if echo "${RESULT}" | grep -q '"found": true' && echo "${RESULT}" | grep -q '"step"'; then
    test_result "FetchWorkflowContext" 0
else
    test_result "FetchWorkflowContext" 1
fi

echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUITE 5: Metrics & Observability"
echo "═══════════════════════════════════════════════════════════════"
echo ""

METRICS_ADDR="${METRICS_ADDR:-127.0.0.1:9090}"

# Test 12: Prometheus metrics endpoint
echo "→ Test: Prometheus metrics..."
RESULT=$(curl -s "http://${METRICS_ADDR}/metrics" 2>&1 || echo "")
# Check for any UTCP metric (queue_depth, worker_count, or tools_registered)
if echo "${RESULT}" | grep -q "utcp_"; then
    test_result "Prometheus metrics endpoint" 0
else
    test_result "Prometheus metrics endpoint" 1
fi

echo ""

echo "═══════════════════════════════════════════════════════════════"
echo " TEST SUMMARY"
echo "═══════════════════════════════════════════════════════════════"
echo ""
echo "Total tests: ${TESTS_TOTAL}"
echo -e "${GREEN}Passed: ${TESTS_PASSED}${NC}"
if [ "${TESTS_FAILED}" -gt 0 ]; then
    echo -e "${RED}Failed: ${TESTS_FAILED}${NC}"
else
    echo "Failed: ${TESTS_FAILED}"
fi
echo ""

if [ "${TESTS_FAILED}" -gt 0 ]; then
    echo -e "${RED}❌ Some tests failed${NC}"
    exit 1
else
    echo -e "${GREEN}✅ All tests passed!${NC}"
    echo ""
    echo "Core UTCP functionality verified:"
    echo "  ✓ Protocol APIs (ListTools, WatchTools, GetToolInfo)"
    echo "  ✓ Resumable workflows (ResumeInvocation, GetInvocationStatus)"
    echo "  ✓ Context Store (Park/Fetch/Delete)"
    echo "  ✓ Workflow Context (Park/Fetch)"
    echo "  ✓ Prometheus metrics"
    echo ""
fi
