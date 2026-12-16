# 5-Minute Quickstart: Crash Recovery + Approval Gate

This walkthrough proves what GoAgent's control plane actually delivers on a
minimal **2-dependency stack** (PostgreSQL + Temporal — no Redis, no
Centrifugo, no NATS required):

1. **Submit a durable Run** (`POST /v1/agentos/runs`) — runs step 1 on Temporal
   and parks durably in `waiting_input`.
2. **Gate a high-risk action** (`POST /v1/agentos/actions`) — enters
   `waiting_approval`, and **rejects** unapproved execution (HTTP 4xx).
3. **`kill -9` the GoAgent process** — zero graceful shutdown, all in-process
   state destroyed.
4. **Restart GoAgent (new PID)** — verify the exact same `run_id` (still at
   step 1) and `action_id` (still `waiting_approval`) survived untouched.
5. **Approve & resume** — approve the action as `oncall-sre@example.com`,
   record execution, signal the recovered Run to advance to step 2, and print
   the durable attempt, event, and governance records.

## Run it (one command, offline mock LLM)

Requires Go 1.26+ and Docker Compose. Uses isolated ports (`15432`, `17233`,
`18082`, `18080`) and cleans up automatically on exit.

```sh
make quickstart-demo
```

Keep the stack running afterward to inspect Swagger (`http://127.0.0.1:18080/swagger`)
or Postgres:

```sh
./scripts/quickstart-demo.sh --keep
```

## Use a real LLM instead of the mock

Point `AGENTFW_LLM_CONFIG_PATH` at your own provider YAML (see
`examples/quickstart-crash-recovery/llm-mock.yaml` for the schema):

```sh
AGENTFW_LLM_CONFIG_PATH=/path/to/your-llm.yaml make quickstart-demo
```
