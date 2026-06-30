#!/usr/bin/env bash
set -euo pipefail

echo "UTCP:partial {\"tokens\":\"starting\",\"progress\":0.1}"
sleep 0.1
echo "UTCP:log {\"level\":\"info\",\"message\":\"running\"}"
sleep 0.1
echo "UTCP:partial {\"tokens\":\"halfway\",\"progress\":0.5}"
sleep 0.1
echo "UTCP:output {\"result\":\"ok\"}"

