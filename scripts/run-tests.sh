#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export GOTOOLCHAIN=local
echo "==> all packages"
go test ./... -count=1 -timeout 90s
echo "OK"
