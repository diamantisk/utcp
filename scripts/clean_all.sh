#!/usr/bin/env bash
set -euo pipefail

# Clean workspace build artifacts and leftover local demo PIDs.
# Usage: scripts/clean_all.sh

echo "Cleaning cargo artifacts..."
cargo clean

echo "Removing leftover PID files (if any)..."
rm -f /tmp/utcp_demo_gw.pid \
      /tmp/utcp_demo_echo.pid \
      /tmp/utcp_demo_inspector.pid \
      /tmp/utcp_demo_mcp.pid \
      /tmp/utcp_gw1.pid \
      /tmp/utcp_gw2.pid || true

echo "Done."

