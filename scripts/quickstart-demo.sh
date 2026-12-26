#!/usr/bin/env bash
set -euo pipefail

# Automated 5-minute quickstart demo:
# Boots ONLY Postgres + Temporal + external demo HTTP agent (zero Redis/Centrifugo/NATS),
# runs GoAgent, submits a durable Run + high-risk Governed Action, sends a REAL
# `kill -9` (SIGKILL) to GoAgent mid-run, restarts GoAgent with a new PID, and
# proves the exact same run_id and approval gate survive and complete cleanly.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_PROJECT="${QUICKSTART_COMPOSE_PROJECT:-goagent-quickstart}"
COMPOSE="docker compose -p ${COMPOSE_PROJECT} -f ${ROOT_DIR}/docker-compose.quickstart.yml"

KEEP_STACK=0
if [[ "${1:-}" == "--keep" ]]; then
  KEEP_STACK=1
fi

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/goagent-quickstart.XXXXXX")"
BIN_PATH="${WORK_DIR}/goagent-app"
STATE_FILE="${WORK_DIR}/state.json"
LOG_BEFORE="${WORK_DIR}/goagent-before-crash.log"
LOG_AFTER="${WORK_DIR}/goagent-after-crash.log"
AGENT_LOG="${WORK_DIR}/demo-agent.log"
ARTIFACTS_DIR="${WORK_DIR}/artifacts"
mkdir -p "${ARTIFACTS_DIR}"

APP_PID=""
AGENT_PID=""

cleanup() {
  local exit_code=$?
  if [[ "${exit_code}" -ne 0 ]]; then
    echo "" >&2
    echo "==> Demo failed (exit=${exit_code}); tail of GoAgent server logs:" >&2
    [[ -f "${LOG_BEFORE}" ]] && { echo "--- before-crash ---" >&2; tail -n 30 "${LOG_BEFORE}" >&2; }
    [[ -f "${LOG_AFTER}" ]] && { echo "--- after-crash ---" >&2; tail -n 30 "${LOG_AFTER}" >&2; }
  fi
  if [[ -n "${APP_PID}" ]] && kill -0 "${APP_PID}" 2>/dev/null; then
    kill "${APP_PID}" 2>/dev/null || true
    wait "${APP_PID}" 2>/dev/null || true
  fi
  if [[ -n "${AGENT_PID}" ]] && kill -0 "${AGENT_PID}" 2>/dev/null; then
    kill "${AGENT_PID}" 2>/dev/null || true
    wait "${AGENT_PID}" 2>/dev/null || true
  fi

  if [[ "${KEEP_STACK}" -eq 0 ]]; then
    echo ""
    echo "==> Cleaning up quickstart stack (${COMPOSE_PROJECT})..."
    ${COMPOSE} down -v --remove-orphans >/dev/null 2>&1 || true
    rm -rf "${WORK_DIR}"
  else
    echo ""
    echo "==> --keep set: stack left running (project=${COMPOSE_PROJECT}, logs in ${WORK_DIR})"
    echo "    Tear down later with: ${COMPOSE} down -v --remove-orphans"
  fi
  exit "${exit_code}"
}
trap cleanup EXIT

start_goagent() {
  local log_file="$1"
  APP_NAME="goagent-quickstart" \
  APP_VERSION="0.1.0" \
  HTTP_PORT="18080" \
  HTTP_USE_PREFORK_MODE="false" \
  LOG_LEVEL="info" \
  PG_POOL_MAX="4" \
  PG_URL="postgres://user@127.0.0.1:15432/db" \
  REDIS_URL="" \
  CENTRIFUGO_BASE_URL="" \
  CENTRIFUGO_API_KEY="" \
  AGENTFW_NATS_URL="" \
  AUTH_HMAC_SECRET="quickstart-dev-secret-not-for-production" \
  AUTH_ISSUER="goagent-quickstart" \
  AUTH_AUDIENCE="goagent" \
  AUTH_PUBLIC_PATHS="/healthz,/swagger/*" \
  AGENTOS_ARTIFACT_STORE_BACKEND="local" \
  AGENTOS_ARTIFACT_STORE_LOCAL_ROOT="${ARTIFACTS_DIR}" \
  AGENTFW_ENABLED="true" \
  AGENTFW_TEMPORAL_ADDRESS="127.0.0.1:17233" \
  AGENTFW_TEMPORAL_NAMESPACE="default" \
  AGENTFW_HTTP_BACKENDS_JSON='[{"name":"python-soc-agent","endpoint":"http://127.0.0.1:18090"}]' \
  AGENTOS_CAPABILITIES_JSON='[{"backend":{"kind":"http","name":"python-soc-agent"},"name":"run","controls":["pause","resume","cancel"]}]' \
  SWAGGER_ENABLED="true" \
  METRICS_ENABLED="false" \
    "${BIN_PATH}" >"${log_file}" 2>&1 &
  APP_PID=$!
}

wait_for_health() {
  local retries=60
  for ((i=1; i<=retries; i++)); do
    if curl -sf "http://127.0.0.1:18080/healthz" >/dev/null 2>&1; then
      return 0
    fi
    if ! kill -0 "${APP_PID}" 2>/dev/null; then
      echo "GoAgent exited unexpectedly! Tail of log:" >&2
      tail -n 40 "$1" >&2 || true
      return 1
    fi
    sleep 0.5
  done
  echo "Timed out waiting for GoAgent /healthz. Tail of log:" >&2
  tail -n 40 "$1" >&2 || true
  return 1
}

echo "==> [Step 1/5] Starting minimal stack (Postgres + Temporal only; zero Redis/Centrifugo/NATS)..."
${COMPOSE} up -d db temporal-admin-tools temporal temporal-create-namespace

echo "==> Starting external demo agent (127.0.0.1:18090)..."
python3 "${ROOT_DIR}/examples/http-backend/python-soc-agent/agent.py" >"${AGENT_LOG}" 2>&1 &
AGENT_PID=$!
for ((i=1; i<=30; i++)); do
  if curl -sf "http://127.0.0.1:18090/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

echo "==> Waiting for Temporal namespace & Nexus endpoint setup..."
for ((i=1; i<=60; i++)); do
  status="$(${COMPOSE} ps -a --format '{{.Service}} {{.State}} {{.ExitCode}}' 2>/dev/null | awk '$1=="temporal-create-namespace"{print $2":"$3}')"
  if [[ "${status}" == "exited:0" ]]; then
    break
  fi
  if [[ "${i}" -eq 60 ]]; then
    echo "Timed out waiting for temporal-create-namespace (last status: ${status:-unknown})" >&2
    ${COMPOSE} logs temporal-create-namespace >&2 || true
    exit 1
  fi
  sleep 1
done

echo "==> [Step 2/5] Building GoAgent binary (with -tags migrate)..."
(cd "${ROOT_DIR}" && CGO_ENABLED=0 go build -tags migrate -o "${BIN_PATH}" ./cmd/app)

echo "==> [Step 3/5] Starting GoAgent server (first process)..."
start_goagent "${LOG_BEFORE}"
wait_for_health "${LOG_BEFORE}"
PID_BEFORE="${APP_PID}"
echo "    GoAgent live on http://127.0.0.1:18080 (PID=${PID_BEFORE})"
echo ""

(cd "${ROOT_DIR}" && BASE_URL="http://127.0.0.1:18080" go run ./examples/quickstart-crash-recovery --phase before-crash --state-file "${STATE_FILE}")

echo ""
echo "=== CRASH INJECTION: kill -9 ${PID_BEFORE} (SIGKILL) ==="
kill -9 "${PID_BEFORE}"
wait "${PID_BEFORE}" 2>/dev/null || true
APP_PID=""

if curl -sf "http://127.0.0.1:18080/healthz" >/dev/null 2>&1; then
  echo "Expected GoAgent to be dead after SIGKILL!" >&2
  exit 1
fi
echo "    Confirmed: PID ${PID_BEFORE} is dead (HTTP connection refused; all in-memory state lost)."

echo ""
echo "==> [Step 4/5] Restarting GoAgent server (brand-new process)..."
start_goagent "${LOG_AFTER}"
wait_for_health "${LOG_AFTER}"
PID_AFTER="${APP_PID}"
echo "    GoAgent back online on http://127.0.0.1:18080 (NEW PID=${PID_AFTER}, was ${PID_BEFORE})"
echo ""

echo "==> [Step 5/5] Verifying recovery, human approval, and resume..."
(cd "${ROOT_DIR}" && BASE_URL="http://127.0.0.1:18080" go run ./examples/quickstart-crash-recovery --phase after-crash --state-file "${STATE_FILE}")
