#!/usr/bin/env bash
# Thin wrapper delegating idempotent OpenFGA store/model bootstrap to cmd/agentos-authz.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${ROOT_DIR}"

exec go run ./cmd/agentos-authz bootstrap "$@"
