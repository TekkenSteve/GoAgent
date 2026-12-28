#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT_DIR}"

echo "[agentfw] running control-plane security, authz, tenant-boundary, and crypto suites"
go test -race -count=1 -shuffle=off -timeout=10m \
  ./agentos/core/... \
  ./internal/authn/... \
  ./internal/authz/... \
  ./internal/controller/restapi/middleware/... \
  ./internal/controller/restapi/v1/request/... \
  ./internal/usecase/mcp/... \
  ./internal/usecase/skill/... \
  ./internal/usecase/channel/... \
  ./pkg/agpkg/...
