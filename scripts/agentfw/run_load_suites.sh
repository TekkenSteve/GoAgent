#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT_DIR}"

echo "[agentfw] running reproducible control-plane concurrency and workflow load suites"
go test -race -count=1 -shuffle=off -timeout=10m \
  ./agentos/temporal/... \
  ./internal/usecase/agentosplan/... \
  ./internal/usecase/agentosaction/... \
  ./internal/usecase/agentosbatch/... \
  ./internal/usecase/agentosprocess/... \
  ./pkg/skillsync/...
