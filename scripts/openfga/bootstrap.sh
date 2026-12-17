#!/usr/bin/env bash
# Idempotently create (or reuse) the GoAgent OpenFGA store and upload
# deploy/openfga/model.json. Prints the AUTHZ_* environment variables to export.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OPENFGA_API_URL="${OPENFGA_API_URL:-http://127.0.0.1:8085}"
OPENFGA_STORE_NAME="${OPENFGA_STORE_NAME:-goagent}"
MODEL_PATH="${OPENFGA_MODEL_PATH:-${ROOT_DIR}/deploy/openfga/model.json}"

if ! command -v curl >/dev/null 2>&1 || ! command -v jq >/dev/null 2>&1; then
  echo "error: curl and jq are required" >&2
  exit 1
fi

auth_args=()
if [ -n "${AUTHZ_OPENFGA_API_TOKEN:-}" ]; then
  auth_args=(-H "Authorization: Bearer ${AUTHZ_OPENFGA_API_TOKEN}")
fi

store_id="$(
  curl -fsS "${auth_args[@]}" "${OPENFGA_API_URL}/stores" \
    | jq -r --arg name "${OPENFGA_STORE_NAME}" '.stores[]? | select(.name == $name) | .id' \
    | head -n 1
)"

if [ -z "${store_id}" ]; then
  store_id="$(
    curl -fsS "${auth_args[@]}" -X POST "${OPENFGA_API_URL}/stores" \
      -H 'Content-Type: application/json' \
      -d "$(jq -nc --arg name "${OPENFGA_STORE_NAME}" '{name: $name}')" \
      | jq -r '.id'
  )"
fi

if [ -z "${store_id}" ] || [ "${store_id}" = "null" ]; then
  echo "error: failed to resolve or create OpenFGA store" >&2
  exit 1
fi

model_id="$(
  curl -fsS "${auth_args[@]}" -X POST "${OPENFGA_API_URL}/stores/${store_id}/authorization-models" \
    -H 'Content-Type: application/json' \
    --data-binary "@${MODEL_PATH}" \
    | jq -r '.authorization_model_id'
)"

if [ -z "${model_id}" ] || [ "${model_id}" = "null" ]; then
  echo "error: failed to upload OpenFGA authorization model" >&2
  exit 1
fi

cat <<EOF
AUTHZ_ENGINE=openfga
AUTHZ_OPENFGA_API_URL=${OPENFGA_API_URL}
AUTHZ_OPENFGA_STORE_ID=${store_id}
AUTHZ_OPENFGA_MODEL_ID=${model_id}
EOF
