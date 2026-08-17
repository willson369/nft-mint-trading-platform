#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
echo "==> Lua concurrent unit tests"
go test ./internal/inventory/ -count=1 -v
echo "==> MQ backlog stress tests"
go test ./test/stress/ -count=1 -v -timeout 60s
echo "OK"
