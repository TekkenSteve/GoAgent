# GoAgent Examples

Every example in this directory imports only the public `agentos/*` packages (enforced by `make check-import-boundary`). Pick the path that matches how you want to evaluate or integrate GoAgent.

## 1. Zero-config quickstarts (start here)

| Example | What it proves | How to run |
| --- | --- | --- |
| [`quickstart-crash-recovery/`](quickstart-crash-recovery/) | Submits a durable Run + high-risk `GovernedAction`, sends a real `kill -9` (`SIGKILL`) to GoAgent mid-run, restarts a fresh process, and completes cleanly on Postgres + Temporal only. | `make quickstart-demo` |
| [`http-backend/python-soc-agent/`](http-backend/python-soc-agent/) | Plugs a ~130-line pure-Python AI SOC agent behind GoAgent's HTTP backend contract (`external-backend-contract.md`) with approval gating and zero Redis/Centrifugo/NATS. | `make byo-agent-demo` |

## 2. Connect your own agent backend

| Example | Backend protocol | Notes |
| --- | --- | --- |
| [`http-backend/`](http-backend/) | HTTP/JSON (`BackendKindHTTP`) | Wire contract + runnable Python SOC agent (`python-soc-agent/`). |
| [`grpc-backend/`](grpc-backend/) | gRPC unary (`BackendKindGRPC`) | Configuration & service contract for gRPC agent runtimes. |
| [`langgraph-temporal/`](langgraph-temporal/) | External Temporal (`BackendKindTemporalExternal`) | Python LangGraph worker bridged as a Temporal-backed AgentOS backend. |
| [`backend-selection/`](backend-selection/) | Policy routing (`RunBackendSelector`) | How to route empty `RunSpec.Backend` requests explicitly by policy. |

## 3. Drive GoAgent over REST

| Example | What it shows | How to run |
| --- | --- | --- |
| [`http/runplan/`](http/runplan/) | Submits a multi-node durable `RunPlanSpec` via `POST /v1/agentos/plans` targeting an external backend (`BACKEND_KIND`, `BACKEND_NAME`) and queries status. | `AUTH_TOKEN=<jwt> go run ./examples/http/runplan` |
| [`client/`](client/) | Thin, stateless Go HTTP client helper (`StartRun`, `GetStatus`, `SignalRun`, `ControlRun`, `WaitForCompletion`, `Do`) used by REST examples. | Imported by `examples/http/*` |
| [`im-bridge/`](im-bridge/) | Bridges Satori / Koishi IM webhook events and interactive approval callbacks to GoAgent's `/v1/agentos/channels/*` governance API. | See [`im-bridge/README.md`](im-bridge/README.md) |

## 4. Embed GoAgent inside a Go host application

| Example | What it shows | How to run |
| --- | --- | --- |
| [`embed-host-app/`](embed-host-app/) | **Recommended**: one-call `agentostemporal.OpenEmbeddedHost` with selective database modules (`control` + `governance` + `rls`), custom Postgres `search_path`, and auto-migration. | See [`embed-host-app/README.md`](embed-host-app/README.md) |
| [`embed/plan/`](embed/plan/) | Direct `agentostemporal.NewPlanRuntime` embedding for multi-node `RunPlanSpec` execution. | `PG_URL=... go run ./examples/embed/plan` |
| [`embed/conversation/`](embed/conversation/) | Embeds `agentos/conversation` (threads → runs → messages + optional outbox) directly in a host process. | `AGENTOS_PG_URL=... go run ./examples/embed/conversation` |

## 5. Type-only contracts (zero engine imports)

| Example | What it shows | How to run |
| --- | --- | --- |
| [`types/`](types/) | Imports only `agentos/core` and `agentos/control` to construct and serialize `RunSpec` and `ToolDef` payloads with zero Temporal or Postgres imports. | `go run ./examples/types` |

---

For multi-agent collaboration patterns (Specialist Fan-out, Orchestrator–Worker, Debate, Swarm/Blackboard) built in user space over these primitives, see [`docs/architecture/collaboration-patterns.md`](../docs/architecture/collaboration-patterns.md).
