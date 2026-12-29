#!/usr/bin/env bash
set -euo pipefail

# End-to-end Bring-Your-Own-Agent (BYO) demo:
# Plugs a ~130-line pure-Python external AI SOC agent into GoAgent via the HTTP
# backend contract on a minimal 2-dependency stack (Postgres + Temporal only).

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_PROJECT="${BYO_COMPOSE_PROJECT:-goagent-byo}"
COMPOSE="docker compose -p ${COMPOSE_PROJECT} -f ${ROOT_DIR}/docker-compose.quickstart.yml"

WORK_DIR="$(mktemp -d "${TMPDIR:-/tmp}/goagent-byo.XXXXXX")"
BIN_PATH="${WORK_DIR}/goagent-app"
APP_LOG="${WORK_DIR}/goagent.log"
AGENT_LOG="${WORK_DIR}/python-soc-agent.log"
ARTIFACTS_DIR="${WORK_DIR}/artifacts"
mkdir -p "${ARTIFACTS_DIR}"

APP_PID=""
AGENT_PID=""

cleanup() {
  local exit_code=$?
  if [[ "${exit_code}" -ne 0 ]]; then
    echo "" >&2
    echo "==> BYO demo failed (exit=${exit_code}); tail of logs:" >&2
    [[ -f "${AGENT_LOG}" ]] && { echo "--- python-soc-agent ---" >&2; tail -n 20 "${AGENT_LOG}" >&2; }
    [[ -f "${APP_LOG}" ]] && { echo "--- goagent ---" >&2; tail -n 30 "${APP_LOG}" >&2; }
  fi
  for pid in "${APP_PID}" "${AGENT_PID}"; do
    if [[ -n "${pid}" ]] && kill -0 "${pid}" 2>/dev/null; then
      kill "${pid}" 2>/dev/null || true
      wait "${pid}" 2>/dev/null || true
    fi
  done
  echo ""
  echo "==> Cleaning up BYO demo stack (${COMPOSE_PROJECT})..."
  ${COMPOSE} down -v --remove-orphans >/dev/null 2>&1 || true
  rm -rf "${WORK_DIR}"
  exit "${exit_code}"
}
trap cleanup EXIT

echo "==> [Step 1/4] Starting minimal stack (Postgres + Temporal only)..."
${COMPOSE} up -d db temporal-admin-tools temporal temporal-create-namespace

for ((i=1; i<=60; i++)); do
  status="$(${COMPOSE} ps -a --format '{{.Service}} {{.State}} {{.ExitCode}}' 2>/dev/null | awk '$1=="temporal-create-namespace"{print $2":"$3}')"
  if [[ "${status}" == "exited:0" ]]; then
    break
  fi
  sleep 1
done

echo "==> [Step 2/4] Starting external Python SOC agent (127.0.0.1:18090)..."
python3 "${ROOT_DIR}/examples/http-backend/python-soc-agent/agent.py" >"${AGENT_LOG}" 2>&1 &
AGENT_PID=$!
for ((i=1; i<=30; i++)); do
  if curl -sf "http://127.0.0.1:18090/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

echo "==> [Step 3/4] Building & starting GoAgent wired to python-soc-agent..."
(cd "${ROOT_DIR}" && CGO_ENABLED=0 go build -tags migrate -o "${BIN_PATH}" ./cmd/app)

APP_NAME="goagent-byo" \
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
AUTH_PUBLIC_PATHS="/healthz" \
AGENTOS_ARTIFACT_STORE_BACKEND="local" \
AGENTOS_ARTIFACT_STORE_LOCAL_ROOT="${ARTIFACTS_DIR}" \
AGENTFW_ENABLED="true" \
AGENTFW_TEMPORAL_ADDRESS="127.0.0.1:17233" \
AGENTFW_TEMPORAL_NAMESPACE="default" \
AGENTFW_HTTP_BACKENDS_JSON='[{"name":"python-soc-agent","endpoint":"http://127.0.0.1:18090"}]' \
AGENTOS_CAPABILITIES_JSON='[{"backend":{"kind":"http","name":"python-soc-agent"},"name":"run","controls":["pause","resume","cancel"]}]' \
SWAGGER_ENABLED="false" \
METRICS_ENABLED="false" \
  "${BIN_PATH}" >"${APP_LOG}" 2>&1 &
APP_PID=$!

for ((i=1; i<=60; i++)); do
  if curl -sf "http://127.0.0.1:18080/healthz" >/dev/null 2>&1; then
    break
  fi
  if ! kill -0 "${APP_PID}" 2>/dev/null; then
    echo "GoAgent exited unexpectedly!" >&2
    exit 1
  fi
  sleep 0.5
done
echo "    GoAgent live (PID=${APP_PID}) -> external Python agent (PID=${AGENT_PID})"

echo ""
echo "==> [Step 4/4] Running AI SOC workflow through GoAgent -> Python agent..."
python3 - <<'PY'
import base64, hashlib, hmac, json, sys, time
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE = "http://127.0.0.1:18080"
SECRET = b"quickstart-dev-secret-not-for-production"
ACCOUNT = "soc-tenant"
PROJECT = "prod-secops"

def make_jwt() -> str:
    hdr = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').rstrip(b"=").decode()
    now = int(time.time())
    payload = base64.urlsafe_b64encode(json.dumps({
        "sub": ACCOUNT, "act": "soc-lead@example.com",
        "iss": "goagent-quickstart", "aud": "goagent",
        "iat": now, "exp": now + 3600,
    }).encode()).rstrip(b"=").decode()
    sig = base64.urlsafe_b64encode(hmac.new(SECRET, f"{hdr}.{payload}".encode(), hashlib.sha256).digest()).rstrip(b"=").decode()
    return f"{hdr}.{payload}.{sig}"

TOKEN = make_jwt()

def req(method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    r = Request(BASE + path, data=data, method=method, headers={
        "Content-Type": "application/json",
        "Authorization": f"Bearer {TOKEN}",
    })
    try:
        with urlopen(r, timeout=15) as resp:
            raw = resp.read().decode().strip()
            if not raw:
                return resp.status, {}
            try:
                return resp.status, json.loads(raw)
            except ValueError:
                return resp.status, {"raw": raw}
    except HTTPError as e:
        raw = e.read().decode().strip()
        try:
            return e.code, json.loads(raw) if raw else {}
        except ValueError:
            return e.code, {"raw": raw}

ts = int(time.time() * 1000)
run_id = f"soc-alert-{ts}"
action_id = f"isolate-host-{ts}"

# 1. Submit Run targeting external HTTP Python agent
code, st = req("POST", "/v1/agentos/runs", {
    "run_id": run_id,
    "project_id": PROJECT,
    "idempotency_key": f"{run_id}:start",
    "user_message": "Triage alert #8841: anomalous lateral SSH from 10.42.8.19 to prod-worker-07",
    "backend": {"kind": "http", "name": "python-soc-agent"},
})
assert code == 202, (code, st)
print(f"  [1] Dispatched to Python agent : run_id={run_id} state={st['lifecycle_state']}")

# 2. Poll until external Python agent completes triage -> waiting_input
for _ in range(40):
    code, st = req("GET", f"/v1/agentos/runs/{run_id}/status")
    assert code == 200, (code, st)
    if st["lifecycle_state"] == "waiting_input":
        break
    time.sleep(0.25)
assert st["lifecycle_state"] == "waiting_input", st
print(f"  [2] Python triage parked       : state={st['lifecycle_state']} reason={st.get('reason','')}")

# 3. File high-risk Governed Action (isolate_host) and prove unapproved execution is blocked
code, act = req("POST", "/v1/agentos/actions", {
    "action_id": action_id,
    "idempotency_key": f"{action_id}:req",
    "project_id": PROJECT,
    "kind": "isolate_host",
    "intent": "Quarantine prod-worker-07 from production VLAN",
    "approval_required": True,
    "approval_timeout_seconds": 3600,
    "resource": {"kind": "run", "resource_id": run_id, "project_id": PROJECT},
    "requested_by": {"kind": "agent", "actor_id": run_id},
    "risk": {"level": "high", "reason": "Host isolation impacts live workloads"},
})
assert code == 202, (code, act)
print(f"  [3] High-risk action gated     : action_id={action_id} state={act['lifecycle_state']}")

code, err = req("POST", f"/v1/agentos/actions/{action_id}/execution?project_id={PROJECT}", {
    "idempotency_key": f"{action_id}:premature",
    "succeeded": True,
    "summary": "unauthorized isolate attempt",
})
assert 400 <= code < 500, (code, err)
print(f"  [4] Gate enforced              : unapproved isolate_host rejected (HTTP {code})")

# 4. SOC lead approves and executes
code, act = req("POST", f"/v1/agentos/actions/{action_id}/approval?project_id={PROJECT}", {
    "idempotency_key": f"{action_id}:approve",
    "approved": True,
    "actor": {"kind": "human", "actor_id": "soc-lead@example.com"},
    "reason": "Confirmed C2 beacon; proceed with VLAN quarantine",
})
assert code == 200 and act["lifecycle_state"] == "ready", (code, act)
code, act = req("POST", f"/v1/agentos/actions/{action_id}/execution?project_id={PROJECT}", {
    "idempotency_key": f"{action_id}:exec",
    "succeeded": True,
    "summary": "prod-worker-07 isolated in quarantine VLAN",
})
assert code == 200 and act["lifecycle_state"] == "executed", (code, act)
print(f"  [5] Approved & executed        : state={act['lifecycle_state']} approval={act['approval_state']}")

# 5. Signal external Python agent through GoAgent to finish
code, _ = req("POST", f"/v1/agentos/runs/{run_id}/signals", {
    "type": "user.message",
    "idempotency_key": f"{run_id}:approved",
    "payload": {"content": f"action {action_id} executed; finalize incident report"},
})
assert code == 202, code

for _ in range(40):
    code, st = req("GET", f"/v1/agentos/runs/{run_id}/status")
    assert code == 200, (code, st)
    if st["lifecycle_state"] == "completed":
        break
    time.sleep(0.25)
assert st["lifecycle_state"] == "completed", st
print(f"  [6] Python agent completed     : state={st['lifecycle_state']} steps={st['progress']['current']}")

code, attempts = req("GET", f"/v1/agentos/runs/{run_id}/attempts")
assert code == 200 and len(attempts) >= 1, (code, attempts)
a = attempts[0]
print(f"  [7] Durable attempt recorded   : attempt={a['attempt_id']} backend={a['backend']['kind']}/{a['backend']['name']} dispatch={a['dispatch_state']}")
print("\n[PASS] External Python agent ran end-to-end under GoAgent control plane + approval gate.")
PY
