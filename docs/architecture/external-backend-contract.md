# External Agent Backend Wire Contract (HTTP & gRPC)

GoAgent is a **backend-agnostic control plane**: your agent logic stays in Python (LangGraph, OpenAI Agents SDK, Claude Agent SDK, CrewAI), TypeScript, Go, or a CLI harness (DSH), while GoAgent owns durability, crash recovery, governed approvals, multi-tenancy, and immutable audit trails.

---

## 1. HTTP Backend Wire Contract

Register any HTTP agent service via `AGENTFW_HTTP_BACKENDS_JSON` (standalone server) or `agentostemporal.WithEmbedHTTPBackend(...)` (Go embedding):

```json
[
  {
    "name": "python-soc-agent",
    "endpoint": "http://127.0.0.1:18090",
    "headers": {
      "X-Service-Token": "optional-shared-secret"
    }
  }
]
```

Your HTTP service implements **4 simple JSON endpoints** (see the complete 90-line zero-dependency reference in [`examples/http-backend/python-soc-agent/agent.py`](../../examples/http-backend/python-soc-agent/agent.py)):

### `POST /runs` — Start a Run (Idempotent on `run_id` / `idempotency_key`)
Request body:
```json
{
  "run_id": "soc-alert-1042",
  "thread_id": "thread-1",
  "account_id": "acct-secops",
  "project_id": "soc-prod",
  "idempotency_key": "soc-alert-1042:start",
  "user_message": "Investigate lateral movement on prod-worker-07",
  "input": {},
  "metadata": {}
}
```
Response (`200 OK` or `202 Accepted`):
```json
{
  "run_id": "soc-alert-1042",
  "lifecycle_state": "running",
  "reason": "triage started",
  "progress": { "current": 0, "total": 2 }
}
```

### `GET /runs/{run_id}/status` — Observe Run Status
Response (`200 OK`):
```json
{
  "run_id": "soc-alert-1042",
  "lifecycle_state": "waiting_input",
  "reason": "Awaiting approved isolate_host action",
  "progress": { "current": 1, "total": 2 }
}
```
Standard lifecycle states: `created`, `running`, `waiting_input`, `paused`, `completed`, `failed`, `canceled`.

### `POST /runs/{run_id}/signals` — Deliver Human/System Signal (Idempotent on `idempotency_key`)
Request body:
```json
{
  "type": "user.message",
  "idempotency_key": "soc-alert-1042:approved",
  "payload": {
    "content": "Action approved and executed. Finalize report."
  }
}
```
Response: `200 OK` or `202 Accepted`.

### `POST /runs/{run_id}/control` — Pause / Resume / Cancel (Idempotent on `idempotency_key`)
Request body:
```json
{
  "operation": "pause",
  "idempotency_key": "soc-alert-1042:pause-1",
  "reason": "operator requested pause"
}
```
Supported operations: `pause`, `resume`, `cancel`. Response: `200 OK` or `202 Accepted`.

---

## 2. Bridging LangGraph / OpenAI Agents SDK / Claude Agent SDK (15-Line Pattern)

```python
# Minimal FastAPI bridge wrapping any Python agent (LangGraph / OpenAI Agents SDK / Claude SDK)
from fastapi import FastAPI
app = FastAPI()
runs = {}  # In production, back with your agent framework's checkpointer (e.g. LangGraph PostgresSaver)

@app.post("/runs")
async def start_run(spec: dict):
    run_id = spec["run_id"]
    if run_id in runs:
        return runs[run_id]  # Idempotent replay
    # Kick off your LangGraph / Agents SDK execution asynchronously
    runs[run_id] = {"run_id": run_id, "lifecycle_state": "running", "progress": {"current": 0}}
    return runs[run_id]

@app.get("/runs/{run_id}/status")
async def run_status(run_id: str):
    return runs[run_id]

@app.post("/runs/{run_id}/signals")
async def signal_run(run_id: str, sig: dict):
    # Forward approved tool decision or human reply to your paused graph/session
    return {"accepted": True}

@app.post("/runs/{run_id}/control")
async def control_run(run_id: str, ctrl: dict):
    runs[run_id]["lifecycle_state"] = "canceled" if ctrl["operation"] == "cancel" else ctrl["operation"]
    return {"accepted": True}
```

## 3. Pairing with Bifrost LLM/MCP Hub + Governed Actions

When a run is started with `mcp_profile_id` (see [`mcp-hub.md`](mcp-hub.md)), GoAgent automatically injects standardized `agentos.mcp.*` keys into `spec.metadata` (`agentos.mcp.profile_id`, `agentos.mcp.gateway_kind`, `agentos.mcp.gateway_endpoint`, `agentos.mcp.virtual_key_ref`, and `agentos.mcp.policy_json`). External backends connect to the shared Bifrost/ContextForge MCP Gateway using that endpoint and call `POST /v1/agentos/mcp/profiles/{profile_id}/evaluate` with `"request_approval": true` before invoking high-risk tools.

1. Point your Python/TS/Go agent's `OPENAI_BASE_URL` / `ANTHROPIC_BASE_URL` at **Bifrost** (`make compose-up-gateway`, `http://127.0.0.1:8088`) — see [`bifrost-llm-hub.md`](bifrost-llm-hub.md).
2. Before any destructive side effect (`isolate_host`, `refund_payment`, `deploy_prod`), have your agent (or orchestrator) submit a **Governed Action** (`POST /v1/agentos/actions`) and park the run in `waiting_input` until a human approves.
3. Post authoritative gateway token/cost receipts to `POST /v1/agentos/usage-facts` for tenant-isolated, append-only audit evidence.
