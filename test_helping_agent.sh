#!/bin/bash

# Test script for helping_agent.v2 flow

echo "Testing helping_agent.v2 flow..."

# Test 1: Simple echo request
echo "Test 1: 'use the echo tool and echo me a hi'"
echo '{
  "start": {
    "flow_name": "helping_agent.v2",
    "inputs": {
      "user_message": "use the echo tool and echo me a hi",
      "assistance_level": "basic"
    },
    "session_id": "test-001",
    "stream_partials": true
  }
}' | timeout 30 grpcurl -d @ -plaintext localhost:50052 orchestrator.v1.FlowOrchestratorV1/ExecuteFlow 2>/dev/null | jq -r '.msg.output.data.response // "No response received"' 2>/dev/null || echo "Test 1 failed or timed out"

echo ""

# Test 2: Echo with quotes
echo "Test 2: 'echo \"hello world\"'"
echo '{
  "start": {
    "flow_name": "helping_agent.v2",
    "inputs": {
      "user_message": "echo \"hello world\"",
      "assistance_level": "basic"
    },
    "session_id": "test-002",
    "stream_partials": true
  }
}' | timeout 30 grpcurl -d @ -plaintext localhost:50052 orchestrator.v1.FlowOrchestratorV1/ExecuteFlow 2>/dev/null | jq -r '.msg.output.data.response // "No response received"' 2>/dev/null || echo "Test 2 failed or timed out"

echo ""

# Test 3: No tools needed
echo "Test 3: 'Hello, how are you?'"
echo '{
  "start": {
    "flow_name": "helping_agent.v2",
    "inputs": {
      "user_message": "Hello, how are you?",
      "assistance_level": "basic"
    },
    "session_id": "test-003",
    "stream_partials": true
  }
}' | timeout 30 grpcurl -d @ -plaintext localhost:50052 orchestrator.v1.FlowOrchestratorV1/ExecuteFlow 2>/dev/null | jq -r '.msg.output.data.response // "No response received"' 2>/dev/null || echo "Test 3 failed or timed out"

echo ""
echo "Tests completed."
