#!/usr/bin/env bash
set -euo pipefail

# Reads one line from stdin and prints it back out
read -r FIRSTLINE || true
echo "FIRSTLINE:${FIRSTLINE}"

