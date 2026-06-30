#!/bin/bash
# Stop UTCP Docker infrastructure

set -e

cd "$(dirname "$0")/.."

echo "🛑 Stopping UTCP Infrastructure..."

if [ "$1" == "--clean" ]; then
    echo "🧹 Removing volumes (this will delete Ollama models)..."
    docker-compose down -v
else
    docker-compose down
fi

echo "✅ UTCP Infrastructure stopped"
echo ""
echo "💡 To also remove volumes (Ollama models, metrics data):"
echo "   ./docker/stop.sh --clean"
echo ""
