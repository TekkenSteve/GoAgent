# Bring Your Own Agent Runtime (Python AI SOC Example)

This example shows how **any external Python agent** (AI SOC responder, Artex
red-team scanner, LangGraph graph, or enterprise service) plugs into GoAgent's
control plane without rewriting its reasoning loop or importing Temporal.

`agent.py` uses only the Python 3 standard library and implements the 4-route
HTTP backend contract (`POST /runs`, `GET /runs/{id}/status`,
`POST /runs/{id}/signals`, `POST /runs/{id}/control`).

## Run the end-to-end demo

```sh
make byo-agent-demo
```

What happens:
1. Boots Postgres + Temporal only (zero Redis/Centrifugo/NATS, zero mock-llm).
2. Starts `examples/http-backend/python-soc-agent/agent.py` on `127.0.0.1:18090`.
3. Starts GoAgent with `AGENTFW_HTTP_BACKENDS_JSON` pointing at `python-soc-agent`.
4. Submits a Run targeting `backend: {kind: "http", name: "python-soc-agent"}`.
5. Gates the high-risk `isolate_host` action behind human approval, rejects
   premature execution, approves it as `soc-lead@example.com`, signals the
   Python agent through GoAgent, and verifies completion (`completed_steps=2`)
   plus durable attempt records (`backend=http/python-soc-agent`).
