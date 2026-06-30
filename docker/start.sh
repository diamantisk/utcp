#!/bin/bash
# Quick start script for UTCP Docker infrastructure

set -e

echo "🚀 Starting UTCP Infrastructure..."
echo ""

# Check if Docker is running
if ! docker info > /dev/null 2>&1; then
    echo "❌ Docker is not running. Please start Docker first."
    exit 1
fi

# Navigate to project root
cd "$(dirname "$0")/.."

# Build images if needed
if [ "$1" == "--build" ]; then
    echo "🔨 Building Docker images..."
    docker-compose build
    echo ""
fi

# Start services
echo "▶️  Starting services..."
docker-compose up -d

# Wait for gateway to be ready
echo ""
echo "⏳ Waiting for gateway to be ready..."
for i in {1..30}; do
    if docker exec utcp-gateway timeout 1 nc -z 127.0.0.1 50051 2>/dev/null; then
        echo "✅ Gateway is ready!"
        break
    fi
    if [ $i -eq 30 ]; then
        echo "❌ Gateway failed to start after 30 seconds"
        echo "   Check logs: docker-compose logs gateway"
        exit 1
    fi
    sleep 1
done

# Show status
echo ""
echo "📊 Service Status:"
docker-compose ps

echo ""
echo "✅ UTCP Infrastructure is running!"
echo ""
echo "🔗 Endpoints:"
echo "   Chat UI:              http://localhost:3001 ⭐"
echo "   Gateway (gRPC):       localhost:50051"
echo "   Orchestrator (gRPC):  localhost:50052"
echo "   Orchestrator (HTTP):  http://localhost:8000"
echo "   Chat WebSocket:       ws://localhost:8080"
echo "   Gateway Metrics:      http://localhost:9090/metrics"
echo "   Prometheus:           http://localhost:9091"
echo "   Grafana:              http://localhost:3000 (admin/admin)"
echo ""
echo "📝 Next steps:"
echo "   1. Open Chat UI:  http://localhost:3001  ⭐"
echo "   2. List tools:    make list-tools"
echo "   3. View logs:     docker-compose logs -f"
echo "   4. Pull models:   make ollama-pull-llama"
echo "   5. Stop all:      make docker-down"
echo ""
