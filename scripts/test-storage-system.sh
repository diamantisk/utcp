#!/bin/bash
# Storage System End-to-End Test Script
# Tests the complete upload flow with Storage Metadata Service + tool-storage + Upload Proxy

set -e

METADATA_URL="${METADATA_URL:-http://localhost:9100}"
UPLOAD_PROXY_URL="${UPLOAD_PROXY_URL:-http://localhost:8090}"

echo "🧪 Storage System End-to-End Test"
echo "=================================="
echo ""

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m' # No Color

# Helper functions
success() {
    echo -e "${GREEN}✅ $1${NC}"
}

info() {
    echo -e "${YELLOW}ℹ️  $1${NC}"
}

error() {
    echo -e "${RED}❌ $1${NC}"
    exit 1
}

# Test 1: Health Checks
echo "Test 1: Health Checks"
echo "----------------------"

info "Checking Storage Metadata Service..."
if curl -sf "$METADATA_URL/health" > /dev/null; then
    success "Storage Metadata Service is healthy"
else
    error "Storage Metadata Service is not responding"
fi

info "Checking Upload Proxy Service..."
if curl -sf "$UPLOAD_PROXY_URL/health" > /dev/null; then
    success "Upload Proxy Service is healthy"
else
    error "Upload Proxy Service is not responding"
fi

echo ""

# Test 2: Create Upload Session
echo "Test 2: Create Upload Session"
echo "------------------------------"

info "Creating upload session..."
SESSION_RESPONSE=$(curl -sf -X POST "$METADATA_URL/api/upload-sessions" \
    -H "Content-Type: application/json" \
    -d '{
        "filename": "test-file.txt",
        "size_bytes": 1024,
        "content_type": "text/plain",
        "tenant_id": "test-tenant",
        "flow_session_id": "test-flow-123",
        "user_id": "test-user",
        "scope": "session",
        "ttl_seconds": 3600
    }')

if [ $? -eq 0 ]; then
    SESSION_ID=$(echo "$SESSION_RESPONSE" | jq -r '.session_id')
    S3_KEY=$(echo "$SESSION_RESPONSE" | jq -r '.s3_key')
    BACKEND_ID=$(echo "$SESSION_RESPONSE" | jq -r '.backend_id')

    success "Upload session created"
    echo "   Session ID: $SESSION_ID"
    echo "   S3 Key: $S3_KEY"
    echo "   Backend: $BACKEND_ID"
else
    error "Failed to create upload session"
fi

echo ""

# Test 3: Get Presigned URL
echo "Test 3: Get Presigned URL"
echo "-------------------------"

info "Getting presigned URL for session $SESSION_ID..."
URL_RESPONSE=$(curl -sf "$METADATA_URL/api/upload-sessions/$SESSION_ID/presigned-url")

if [ $? -eq 0 ]; then
    UPLOAD_URL=$(echo "$URL_RESPONSE" | jq -r '.upload_url')
    METHOD=$(echo "$URL_RESPONSE" | jq -r '.method')

    success "Presigned URL retrieved"
    echo "   Method: $METHOD"
    echo "   URL: ${UPLOAD_URL:0:80}..."
else
    error "Failed to get presigned URL"
fi

echo ""

# Test 4: Upload File
echo "Test 4: Upload File"
echo "-------------------"

# Create test file
TEST_FILE="/tmp/test-upload-$$. txt"
echo "This is a test file content for storage system testing" > "$TEST_FILE"

info "Uploading test file..."

# Determine upload method based on URL
if [[ "$UPLOAD_URL" == *"$UPLOAD_PROXY_URL"* ]]; then
    # Proxy upload (multipart)
    info "Using Upload Proxy (multipart upload)..."
    UPLOAD_RESULT=$(curl -sf -X POST "$UPLOAD_URL" \
        -F "file=@$TEST_FILE" \
        -H "X-Tenant-ID: test-tenant")

    if [ $? -eq 0 ]; then
        success "File uploaded via Upload Proxy"
        echo "$UPLOAD_RESULT" | jq '.'
    else
        error "Failed to upload file via Upload Proxy"
    fi
else
    # Presigned URL upload (direct S3)
    info "Using Presigned URL (direct upload)..."
    curl -sf -X "$METHOD" "$UPLOAD_URL" \
        -H "Content-Type: text/plain" \
        --data-binary "@$TEST_FILE" > /dev/null

    if [ $? -eq 0 ]; then
        success "File uploaded via presigned URL"
    else
        error "Failed to upload file via presigned URL"
    fi
fi

# Cleanup test file
rm -f "$TEST_FILE"

echo ""

# Test 5: Verify Upload
echo "Test 5: Verify Upload"
echo "---------------------"

info "Verifying upload for session $SESSION_ID..."
VERIFY_RESPONSE=$(curl -sf -X POST "$METADATA_URL/api/upload-sessions/$SESSION_ID/verify" \
    -H "Content-Type: application/json" \
    -d '{}')

if [ $? -eq 0 ]; then
    STATUS=$(echo "$VERIFY_RESPONSE" | jq -r '.status')
    SIZE=$(echo "$VERIFY_RESPONSE" | jq -r '.size_bytes')
    ETAG=$(echo "$VERIFY_RESPONSE" | jq -r '.etag')

    success "Upload verified"
    echo "   Status: $STATUS"
    echo "   Size: $SIZE bytes"
    echo "   ETag: $ETAG"
else
    error "Failed to verify upload"
fi

echo ""

# Test 6: Get Session Status
echo "Test 6: Get Session Status"
echo "--------------------------"

info "Getting session status..."
STATUS_RESPONSE=$(curl -sf "$METADATA_URL/api/upload-sessions/$SESSION_ID")

if [ $? -eq 0 ]; then
    STATUS=$(echo "$STATUS_RESPONSE" | jq -r '.status')
    SCOPE=$(echo "$STATUS_RESPONSE" | jq -r '.scope')

    success "Session status retrieved"
    echo "   Status: $STATUS"
    echo "   Scope: $SCOPE"
else
    error "Failed to get session status"
fi

echo ""

# Test 7: List Files by Scope
echo "Test 7: List Files by Scope"
echo "---------------------------"

info "Listing files for session scope..."
LIST_RESPONSE=$(curl -sf "$METADATA_URL/api/files?scope=session&scope_id=test-flow-123")

if [ $? -eq 0 ]; then
    FILE_COUNT=$(echo "$LIST_RESPONSE" | jq -r '.total')

    success "Files listed"
    echo "   Total files: $FILE_COUNT"

    if [ "$FILE_COUNT" -gt 0 ]; then
        echo "   Files:"
        echo "$LIST_RESPONSE" | jq -r '.files[] | "   - \(.filename) (\(.size_bytes) bytes)"'
    fi
else
    error "Failed to list files"
fi

echo ""

# Test 8: Cleanup Files
echo "Test 8: Cleanup Files"
echo "---------------------"

info "Cleaning up session-scoped files (dry-run)..."
CLEANUP_RESPONSE=$(curl -sf -X POST "$METADATA_URL/api/cleanup" \
    -H "Content-Type: application/json" \
    -d '{
        "scope": "session",
        "scope_id": "test-flow-123",
        "include_statuses": ["completed"],
        "dry_run": true
    }')

if [ $? -eq 0 ]; then
    DELETE_COUNT=$(echo "$CLEANUP_RESPONSE" | jq -r '.deleted_count')

    success "Cleanup dry-run completed"
    echo "   Files to delete: $DELETE_COUNT"

    if [ "$DELETE_COUNT" -gt 0 ]; then
        echo "   Files:"
        echo "$CLEANUP_RESPONSE" | jq -r '.files_deleted[] | "   - \(.s3_key) (\(.size_bytes) bytes)"'
    fi
else
    error "Failed to run cleanup dry-run"
fi

echo ""

# Test 9: Actual Cleanup (optional)
echo "Test 9: Actual Cleanup"
echo "----------------------"

read -p "Do you want to actually delete the files? (y/N) " -n 1 -r
echo
if [[ $REPLY =~ ^[Yy]$ ]]; then
    info "Performing actual cleanup..."
    CLEANUP_RESPONSE=$(curl -sf -X POST "$METADATA_URL/api/cleanup" \
        -H "Content-Type: application/json" \
        -d '{
            "scope": "session",
            "scope_id": "test-flow-123",
            "include_statuses": ["completed"],
            "dry_run": false
        }')

    if [ $? -eq 0 ]; then
        DELETE_COUNT=$(echo "$CLEANUP_RESPONSE" | jq -r '.deleted_count')

        success "Cleanup completed"
        echo "   Files deleted: $DELETE_COUNT"
    else
        error "Failed to perform cleanup"
    fi
else
    info "Skipping actual cleanup"
fi

echo ""

# Summary
echo "=================================="
echo "✅ All tests passed successfully!"
echo "=================================="
echo ""
echo "Summary:"
echo "- Created upload session: $SESSION_ID"
echo "- Uploaded file: $S3_KEY"
echo "- Verified upload: $STATUS"
echo "- Backend: $BACKEND_ID"
echo ""
echo "Storage System is working correctly! 🎉"
