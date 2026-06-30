#!/bin/bash
# Generate Python protobuf stubs from UTCP proto files

set -e

cd "$(dirname "$0")"

echo "Generating Python protobuf stubs..."

# Install requirements if needed
if ! python3 -c "import grpc" 2>/dev/null; then
    echo "Installing Python gRPC dependencies..."
    pip3 install -r requirements.txt
fi

# Generate stubs
python3 -m grpc_tools.protoc \
    -I../../../proto \
    --python_out=. \
    --grpc_python_out=. \
    ../../../proto/utcp/v1/utcp.proto

# Fix imports in generated files (gRPC tools sometimes generates incorrect imports)
if [[ "$OSTYPE" == "darwin"* ]]; then
    # macOS
    sed -i '' 's/import utcp_pb2/from . import utcp_pb2/g' utcp/v1/utcp_pb2_grpc.py 2>/dev/null || true
else
    # Linux
    sed -i 's/import utcp_pb2/from . import utcp_pb2/g' utcp/v1/utcp_pb2_grpc.py 2>/dev/null || true
fi

echo "✓ Proto generation complete!"
echo "Generated files:"
find utcp -name "*.py" -type f

echo ""
echo "You can now run the worker:"
echo "  python3 mock_asr_worker.py"
