# GoAgent

> **GoAgent** is an open-source **durable control plane for long-running agent workloads**, built on Temporal and PostgreSQL. Bring your agent runtime — submit runs, gate risky actions behind human approval, survive `kill -9` crashes, and track execution through one API.

[![Web Framework](https://img.shields.io/badge/Fiber-Web%20Framework-blue)](https://github.com/gofiber/fiber)
[![Workflow Engine](https://img.shields.io/badge/Temporal-Workflow%20Engine-blue)](https://temporal.io/)
[![Event Backbone](https://img.shields.io/badge/NATS%20JetStream-Event%20Backbone-blue)](https://nats.io/)
[![SQL Compiler](https://img.shields.io/badge/sqlc-Type--Safe%20SQL-blue)](https://sqlc.dev/)
[![Database Migrations](https://img.shields.io/badge/golang--migrate-Schema%20Updates-blue)](https://github.com/golang-migrate/migrate)
[![Logging](https://img.shields.io/badge/ZeroLog-Structured%20Logging-blue)](https://github.com/rs/zerolog)
[![Metrics](https://img.shields.io/badge/Prometheus-Metrics%20Integration-blue)](https://github.com/ansrivas/fiberprometheus)

## What you get

- 🛡 **Durable runs and plans** — a three-day conversation survives crashes, deploys, and multi-day waits; the lifecycle lives in workflows, not in memory.
- 🔌 **Any agent backend** — LangGraph, Claude Agent SDK, OpenAI Agents SDK, DeepSeek Harness (DSH), or any HTTP/gRPC/Temporal service, behind one contract ([`external-backend-contract.md`](docs/architecture/external-backend-contract.md)).
- 🚦 **Governed actions** — risky work passes dry-run, risk evaluation, approval, execution, and compensation before it touches anything real.
- 🧾 **Audit that holds up** — decisions, evidence, actors, and rationale land in a hash-chained, tamper-evident ledger.
- 📺 **Streaming built in** — live progress over SSE; big payloads stay in claim-check stores and never bloat workflow history.
- 💳 **Bifrost LLM/MCP hub & immutable usage facts** — delegate multi-provider routing, pricing, and MCP proxying to standalone [Bifrost](docs/architecture/bifrost-llm-hub.md) while GoAgent records tamper-evident `usage_facts` and gates destructive MCP tools ([`mcp-hub.md`](docs/architecture/mcp-hub.md)).
- 🧩 **Platform hubs included (opt-in)** — [OpenFGA](docs/architecture/openfga-authz.md) ReBAC authorization, 4-tier [Skill Hub](docs/architecture/skill-hub.md) with next-turn CoW sync & signed/encrypted `.agpkg` bundles, and zero-AI [IM Center](docs/architecture/im-center.md) (`Koishi + Satori` / `octop-gateway`) with group/DM bindings & interactive approval cards.
- 🏢 **Multi-tenancy end to end** — account/project scoping enforced down to fail-closed row-level security (RLS) policies.

## Quick start

Requires Go 1.26+, Docker, and Docker Compose.

### 1. Run the 5-minute crash-recovery & approval demo (Postgres + Temporal only)

No API key, Redis, Centrifugo, or NATS required. One command boots a minimal Postgres + Temporal + external Python demo agent stack on isolated ports, starts GoAgent, submits a durable Run and a high-risk Governed Action, **`kill -9`s GoAgent mid-run**, restarts a fresh process, proves the exact same `run_id` and pending approval survive, approves the action, and resumes to completion:

```sh
make quickstart-demo
```

Verified output ([`examples/quickstart-crash-recovery`](examples/quickstart-crash-recovery/)):

```text
=== PHASE 1: Submit Durable Agent Run & High-Risk Governed Action ===
  [1] Run accepted     : run_id=incident-run-1796824699190 state=created
  [2] Step 1 durable   : run_id=incident-run-1796824699190 state=waiting_input completed_steps=1
  [3] Action gated     : action_id=action-restart-1796824699190 state=waiting_approval approval=pending
  [4] Gate enforced    : unapproved execution rejected (HTTP 400)

=== CRASH INJECTION: kill -9 136292 (SIGKILL) ===
    Confirmed: PID 136292 is dead (HTTP connection refused; all in-memory state lost).

==> Restarting GoAgent server (NEW PID=136423, was 136292)

=== PHASE 2: Verify Survival After SIGKILL, Approve & Complete ===
  [5] Run survived     : run_id=incident-run-1796824699190 state=waiting_input completed_steps=1 (step 1 NOT re-run)
  [6] Action survived  : action_id=action-restart-1796824699190 state=waiting_approval approval=pending
  [7] Operator approved: action_id=action-restart-1796824699190 state=ready approval=approved
  [8] Action executed  : action_id=action-restart-1796824699190 state=executed execution=succeeded
  [9] Run resumed      : run_id=incident-run-1796824699190 state=waiting_input completed_steps=2

[PASS] Run and approval gate survived SIGKILL and completed cleanly.
```

### 2. Bring your own external agent (Python AI SOC demo, zero native LLM)

Run GoAgent as a pure control plane governing an external Python HTTP agent ([`examples/http-backend/python-soc-agent`](examples/http-backend/python-soc-agent/)) — Postgres + Temporal only, zero Redis/Centrifugo/NATS, and no native LLM config:

```sh
make byo-agent-demo
```

### 3. Full local development stack

Redis, Centrifugo, and NATS JetStream are all optional for single-node development (leave their URLs empty to use in-process defaults). To start the full multi-process stack:

```sh
# Once: generate development credentials (.env). The stack refuses to
# start without them, and the repository ships none.
make dev-secrets

# Start full dependencies: Postgres, Redis, NATS JetStream, Centrifugo, Temporal
make compose-up

# Run the application (builds with the migrate tag and applies migrations)
make run
```

- REST API: `http://127.0.0.1:8080` — [`/healthz`](http://127.0.0.1:8080/healthz), [`/metrics`](http://127.0.0.1:8080/metrics), [`/swagger`](http://127.0.0.1:8080/swagger)
- Optional platform hubs: `make compose-up-gateway` (Bifrost LLM + MCP Hub `:8088`), `make compose-up-authz` (OpenFGA `:8085`), `make compose-up-im` (Koishi + Satori IM Console `:5140`)
- Core stack in Docker (auto-migrates): `make compose-up-all`
- Everything in one command (app + migrations + Bifrost + OpenFGA + Koishi IM): `make compose-up-full`
- Integration tests (container network): `make compose-up-integration-test`

## The problem

It always lands the same way, around 3 a.m.: the model called your payments tool, the pod restarted mid-run, and the channel is asking what the agent actually did to the data — and nobody can prove it.

The model is one layer of the product, not the product. Model upgrades improve that layer for free — and leave everything around it untouched. A product whose core loop includes long-running AI work still has to answer, in engineering: what happens when the process dies mid-run, how a three-day conversation survives restarts, who approved that tool call, what exactly did the agent do to my data, and what did it cost.

Every AI product team hand-rolls the same unglamorous machinery to answer those questions — run lifecycle, crash-safe task queues, tool dispatch, progress streaming, artifact storage, audit trail, usage metering. None of that machinery knows anything about the product. A flashcard studio and a security-operations platform need the *same* half; only their nouns differ.

Five distributed-systems problems, each amplified by non-deterministic reasoning:

| Production problem | What agents add | What the system must own |
|---|---|---|
| Long-running work | conversations, approvals, watch cycles span days | durable waits, timers, crash recovery |
| External side effects | the model *will* call your payment and notification tools | idempotency, retry, compensation, approval gates |
| Non-deterministic decisions | one goal, many reasoning paths | policy gates, budgets, recorded rationale |
| Many actors | teams, agents, and humans at once | contracts, isolation, authorization |
| Constant change | prompts, tool schemas, and policies drift | versioned schemas, controlled migration |

GoAgent is that machinery, productized. The LLM keeps the uncertain cognitive steps; a durable workflow owns the certain lifecycle and governance around them.

## What GoAgent is

```mermaid
graph TB
    subgraph PRODUCTS["Your products — any domain"]
        direction LR
        P1["a flashcard studio<br/>(conversation-driven crafting)"]
        P2["a security-ops platform"]
        P3["a dev tool · a game · anything<br/>with long-running AI work"]
    end

    subgraph AGENTOS["GoAgent / AgentOS"]
        CP["Agent Control Plane<br/>runs · plans · signals · capabilities"]
        PP["Durable Process Platform<br/>resources · ledger · governed actions · worksets"]
        NX["Nexus API<br/>durable cross-service operations"]
    end

    subgraph STATE["Durability & facts"]
        T["Temporal<br/>state · timers · retries · recovery"]
        N["NATS JetStream<br/>transactional outbox → projections · mirrors"]
        P[("Postgres<br/>ledger · hash-chained audit · projections")]
    end

    subgraph BACKENDS["Agent backends"]
        LG["LangGraph · ADK · OpenAI<br/>agent runtimes"]
        DSH["DeepSeek Harness (DSH)<br/>coding agent harnesses"]
        EXT["Any HTTP · gRPC ·<br/>external Temporal service"]
    end

    PRODUCTS -->|"engine-neutral contracts<br/>agentos/core · control · process"| AGENTOS
    CP --> BACKENDS
    PP --> STATE
    NX --> T
```

Three decisions carry the design:

- **Your nouns stay yours.** Domain work arrives as generic `ResourceRef`s — a card pack and a security case are the same primitive to AgentOS. It never learns your domain model, and your product never learns its internals: the public contracts (`agentos/core`, `agentos/control`, `agentos/process`) import no execution engine at all, locked by `make check-import-boundary`.
- **The control plane owns orchestration; backends own execution.** GoAgent starts, signals, controls, and observes *backend-owned* runs and composes them into durable cross-backend plans. A backend is a LangGraph or ADK service, a DeepSeek Harness (DSH) runtime, or any HTTP/gRPC/Temporal service — the graph, steps, and tools inside it stay there.
- **Big payloads never enter workflow history.** Prompts, tool I/O, and evidence live in external stores and are referenced by claim-check; the workflow keeps state, commands, and references. Committed facts flow from a transactional outbox onto JetStream to projections, mirrors, and analytics; REST, MCP, and consoles read Postgres read-models, never high-frequency workflow queries.

## An event's life

The data plane is facts flowing one way. Follow a single committed fact through the system:

1. **A run executes.** An external backend — LangGraph, DSH, or any HTTP/gRPC/Temporal service — does the cognitive work. Big payloads (prompts, tool I/O, evidence) go to external stores by claim-check; workflow history keeps state, commands, and references.
2. **The fact commits with its state.** The domain writes the event and the state it describes in *one* Postgres transaction, into a transactional outbox. A crash between commit and publish loses nothing: the fact is already durable.
3. **One drainer publishes it.** A single publisher per deployment turns outbox records into JetStream records — a versioned envelope with a stable event id (redeliveries deduplicate on it), an entity ref (the ordering shard), and tenant scoping.
4. **Projections consume it back.** A durable consumer replays the log into Postgres read-models. The run timeline is reconstructible from the log alone; a rebuilt table heals by replay, not by re-publishing.
5. **Readers never touch the workflow.** REST, MCP, and consoles query Postgres read-models; live UI deltas stream separately over SSE/Centrifugo and never enter the streams.

The extension point falls out of that shape: an analytics engine is just consumer #2. When cross-run aggregation outgrows Postgres — cost accounting over millions of runs, audit forensics, eval metrics — a ClickHouse sink subscribes to the same log under its own durable name and backfills from the oldest retained record. Producers never learn it exists. The one decision worth making early is the log's retention: stream limits are the contract every consumer, present and future, replays against.

The backbone is opt-in per deployment — an empty URL runs the service without the fact log, and domains that enqueue outbox rows keep working untouched.

## In practice

[Kardcraft](https://github.com/TekkenSteve/Kardcraft) — a conversation-driven flashcard crafting product for spaced repetition — runs on this design. Its LangGraph card-production graphs are an AgentOS backend; its Go task orchestrator is a downstream consumer of `agentos.PlanRuntime`. One measure of the boundary: the orchestrator's AgentOS adapter is, by its own contract, *the only Kardcraft package that knows AgentOS types*.

## The guarantees

The audit checklist a platform reviewer actually runs down:

- **Durable** — runs and plans survive crashes, deployments, and multi-day waits; `run.status` over Nexus is a bounded-staleness snapshot (≈5s), never a blocking backend call.
- **Backend-agnostic** — LangGraph, ADK, DeepSeek Harness (DSH), HTTP, gRPC, and external Temporal runs sit behind one contract; batch items stay bounded by capability limits instead of exploding into plan nodes.
- **Governed** — risky work passes through dry-run, risk evaluation, approval, execution, cancellation, and compensation (`GovernedActionRuntime`), with immutable call-content binding and atomic state transitions. Remote side-effect idempotency still depends on the target system.
- **Auditable** — decisions, evidence refs, actors, and rationale land in a ledger; the audit log is hash-chained and tamper-evident.
- **Metered & billable** — immutable `usage_facts` are recorded via `/v1/agentos/usage-facts`, while multi-provider LLM routing, pricing tables, and billing engines are delegated to [Bifrost](docs/architecture/bifrost-llm-hub.md) or host finance systems.
- **Multi-tenant** — account/project scoping enforced end to end, including row-level tenant keys in the schema.
- **Engine-neutral** — the public contracts have zero Temporal imports; Temporal lives entirely in the `agentos/temporal` adapter and could be exchanged without touching a consumer.
- **Interop edge** — `cmd/agentos-plan` validates plans, emits JSON Schema authoring contracts, and imports/exports [Serverless Workflow](https://serverlessworkflow.io/) as an exchange format.

## Where it sits

Every layer of the agent stack is having its moment. They solve different problems:

| Kind | Examples | Unit of service | What they optimize |
|---|---|---|---|
| Companion agents | OpenClaw (🦞), Hermes, Muse, Cue, Grokbot | one person's attention | personality, personal context, chat channels |
| Autonomous task products | Manus | one task deliverable | end-to-end completion in a vendor sandbox |
| Coding agent harnesses | DeepSeek Harness, Claude Code, Codex | one developer's session | the agent loop: tools, sandbox, review |
| Agent frameworks | LangGraph, CrewAI | your application's code | building one agent app |
| **GoAgent (AgentOS)** | **this repo** | **one product's agent workload** | durability, governance, audit, billing, tenancy — as a platform the product owns |

**Is GoAgent a harness?** No. A harness is the cockpit for *one* agent loop — it drives tools, sandbox, and review for one developer at a terminal. GoAgent is air-traffic control for *many* backend-owned runs — lifecycle, governance, and audit for the whole workload. They compose rather than compete: a harness-built agent (or any HTTP/gRPC/Temporal service) plugs in as one backend behind the control plane, which is exactly how LangGraph and OpenCode-style runtimes already sit inside it. And GoAgent is not a framework you code against in-process — it is infrastructure your product *uses*, over REST, Go embedding, or type-only contracts.

## API surface

Versioned REST under `/v1`; full reference at [`/swagger`](http://127.0.0.1:8080/swagger). The shape:

| Area | Representative endpoints |
|---|---|
| Runs | `POST /v1/agentos/runs` · `GET /runs/{id}/status` · `GET /runs/{id}/attempts` · `POST /runs/{id}/control` · `GET /runs/{id}/commands` |
| Durable plans | `POST /v1/agentos/plans` · `GET /plans/{id}/status` · `GET /plans/{id}/events` (SSE) · `GET /plans/{id}/audits` · `GET /plans/{id}/artifacts/{id}` |
| Authoring | `GET /v1/agentos/plans/schemas/{kind}` · `GET /v1/agentos/plans/author` · `cmd/agentos-plan` (validate / schema / Serverless Workflow in/out) |
| Metering & MCP Hub | `POST/GET /v1/agentos/usage-facts` · `POST/GET/DELETE /v1/agentos/mcp/profiles` · `POST /v1/agentos/mcp/profiles/{id}/evaluate` |
| Skill Hub & `.agpkg` | `POST /v1/agentos/catalog/skills/releases` · `POST /import` · `PUT /bindings` · `POST /bindings/{id}/rollback` · `GET /manifest` (ETag 304) · `GET /blobs/{sha256}` |
| IM Center | `POST/GET /v1/agentos/channels/instances` · `PUT/GET/DELETE /bindings` · `POST /inbound` · `POST /approvals/callback` · `GET /audits` |

## Project structure

A small public **AgentOS boundary** plus adapters and an application shell. Implementation packages under `internal/` are not public contracts.

```text
Public ports (engine-neutral, zero Temporal imports)
  agentos/core          # signals, controls, events, artifacts, tools, errors
  agentos/control       # run + plan contracts, capabilities, backend refs
  agentos/process       # resources, ledger, governed actions, batches, projections
  agentos/platform      # composition facade when an app wants both planes
  agentos/conversation  # threads → runs → messages: the embeddable session library
  agentos/stream        # streaming data-plane contracts

Default adapter
  agentos/temporal   # Temporal + Postgres + Redis + artifact store
  agentos/nexusapi   # versioned Nexus service contract

Application shell (not public)
  internal/controller   # REST transport
  internal/usecase      # application use cases (incl. mcp, skill, channel, eventing, billing)
  internal/repo         # persistence only (sqlc-first Postgres, memory, outbox)
  internal/adapter      # outbound adapters (http/grpc/dsh/temporal backends, artifact blobs, stream buses)
  internal/authz        # tenant + OpenFGA ReBAC authorizers
  internal/temporal     # Temporal client/worker bootstrap
  internal/app, cmd/    # wiring and entry points (incl. agentos-migrate, agentos-plan, agentos-pack)
  pkg/agpkg, skillsync  # reusable .agpkg v1 codec & 3-tier CoW backend skill sync library
```

Two rules keep the boundary honest: `agentos/control` never imports `agentos/process` (agent runs don't know business semantics), and `agentos/process` never imports `agentos/control` (durable processes exist without agent execution). SQL lives in `internal/repo/persistent/queries/*.sql` and is compiled to type-safe bindings by `make sqlc` — no ORM, no runtime SQL assembly.

## Usage modes

1. **Standalone server** — run GoAgent as a service; your product talks to it over the REST control plane.
2. **Go library embedding** — import the AgentOS boundary, boot it with the default adapter:

```go
import (
    agentos "github.com/TekkenSteve/GoAgent/agentos/control"
    agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
    "github.com/TekkenSteve/GoAgent/migrations"
)

host, _ := agentostemporal.OpenEmbeddedHost(ctx, pgURL,
    agentostemporal.WithEmbedModules(migrations.ModuleControl, migrations.ModuleGovernance, migrations.ModuleRLS),
    agentostemporal.WithEmbedAutoMigrate(true),
    agentostemporal.WithEmbedTemporal("127.0.0.1:7233", "default"),
    agentostemporal.WithEmbedHTTPBackend(agentostemporal.HTTPBackendConfig{
        Name: "python-soc-agent", Endpoint: "http://127.0.0.1:18090",
    }),
)
defer host.Close()

status, _ := host.Runs.Start(ctx, &agentos.RunSpec{ /* … */ })
```

3. **Public types only** — import `agentos/core` and `agentos/control` for shared contracts.

Runnable examples for every mode live in [`examples/`](examples/) (REST, embed, types).

## Development

```sh
make sqlc                # regenerate type-safe SQL bindings (required after query/schema changes)
make swag-v1             # regenerate Swagger docs
make mock                # regenerate gomock mocks
make test                # unit tests (-race)
make compose-up-integration-test   # integration suite inside the container network
make linter-golangci     # lint
make check-import-boundary        # enforce engine-neutral public contracts
make check-workflow-determinism   # Temporal workflow determinism
```

Configuration is 12-factor, environment-only — see [config/config.go](config/config.go) and [.env.example](.env.example). Migrations live in seven independent, foreign-key-free, schema-agnostic embedded modules under [`migrations/`](migrations/) (`control`, `governance`, `conversation`, `metering`, `catalog`, `channel`, `rls`), each tracked in its own `schema_migrations_<module>` table so host applications can install only the modules they embed (`AGENTOS_MIGRATION_MODULES` / `cmd/agentos-migrate`). Tracing is OpenTelemetry (`TRACING_ENABLED`), metrics Prometheus, logging zerolog. See [CONTRIBUTING.md](CONTRIBUTING.md) for architectural guardrails, coding standards, and PR checklists, and [docs/architecture/refactor-roadmap.md](docs/architecture/refactor-roadmap.md) for the architecture & P3 platform hub docs.

## Outlook

- **The kernel is a detail.** Public contracts never mention the execution engine; Temporal lives in one adapter. A different durable kernel could replace it without touching a single consumer.
- **Promises over polling.** The Nexus surface grows toward durable cross-service operations that hold across crashes for seconds or days with explicit idempotency and reconciliation, instead of ad-hoc status polling.
- **Facts flow one way.** The transactional-outbox → JetStream backbone becomes the canonical fact feed: projections, mirrors, analytics, and replay subscribe; UI deltas stream separately over Centrifugo and never enter the streams.
- **MCP as the tool lingua franca.** External MCP gateways ([Bifrost / ContextForge](docs/architecture/mcp-hub.md)) pair with GoAgent's per-tenant MCP profiles and approval gates; capability and artifact-schema catalogs are versioned JSON Schema — the substrate an agent marketplace needs before it needs agents.
- **Agents as utilities.** The endgame is agent work you can run like electricity: metered by the ledger, tamper-evident by the audit chain, fenced by governed actions — boring in exactly the way infrastructure should be.

## References

- [Temporal](https://temporal.io/) · [NATS JetStream](https://nats.io/) · [Centrifugo](https://centrifugal.dev/) · [sqlc](https://sqlc.dev/)
- [Clean Architecture](https://blog.cleancoder.com/uncle-bob/2012/08/13/the-clean-architecture.html) · [The Twelve-Factor App](https://12factor.net/)

## License

MIT License — see [LICENSE](LICENSE).
