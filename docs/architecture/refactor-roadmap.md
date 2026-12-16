# GoAgent Architecture Refactoring Roadmap

> **Positioning**: GoAgent is a **Durable Multi-Runtime Agent Workload Control Plane** built on **Temporal + PostgreSQL** — serving embedded host applications (e.g. Kardcraft), AI SOC platforms, red-team automation (e.g. Artex), and enterprise middle-platforms.
>
> **Core Engineering Principles** (codified in [`CONTRIBUTING.md`](../../CONTRIBUTING.md) and [`AGENTS.md`](../../AGENTS.md)):
> - Control-plane-first, backend-agnostic; delegate LLM routing/pricing/billing to standalone **[Bifrost AI Gateway](bifrost-llm-hub.md)** (or host finance systems), sandboxes to external runtimes, and vertical tools to MCP / external agents.
> - Zero database foreign keys, zero hardcoded `public.` prefixes, per-module independent embedded migrations (`schema_migrations_<module>`), and Go+CAS state machines instead of business-logic PL/pgSQL triggers.
> - Clean directory boundaries: `internal/repo/` = persistence only; outbound adapters live in `internal/adapter/`; Temporal bootstrap lives in `internal/temporal/`.

---

## Audit Tracker (7-Point Architecture Review → Execution Status)

| # | Audit Finding | Status | What Landed / What Remains |
| --- | --- | --- | --- |
| 1 | **Migrations**: monolithic baseline, `public.` hardcoding, single `MinSchemaVersion`, business-state-machine PL/pgSQL triggers | **Done** | 5 independent embedded modules (`control`, `governance`, `conversation`, `metering`, `rls`), per-module `schema_migrations_<module>`, zero `public.`, dynamic RLS, `agentos.CheckModules` (`f8697fe`), and business-state-machine triggers (`enforce_delivered_plan_command_audit`, `enforce_plan_command_status_lifecycle`) moved into Go + optimistic SQL CAS (keeping only pure append-only/identity-immutability guards in SQL). |
| 2 | **Foreign Keys**: 41 FKs incl. `audit_logs ON DELETE CASCADE` and cross-table write-lock contention | **Done** | Zero database FKs across all 5 modules, verified by `assertNoPostgresForeignKeys`; explicit transactional delete in `AgentRepo.Delete` (`f8697fe`). |
| 3 | **Directory Structure**: `internal/agentfw/` + 16k-LOC `internal/repo/` junk drawer mixing persistence with adapters/tools/LLM clients | **Done** | Deleted `internal/agentfw/` completely (Temporal bootstrap → `internal/temporal/{config,runtime}`, event ingest → `internal/usecase/eventing`), moved outbound adapters (`agentos`, `artifact`, `stream`) to `internal/adapter/`, leaving `internal/repo/` strictly for persistence (`a6b28c8`). |
| 4 | **Design Patterns**: `app.go` 1,155-LOC God file, procedural backend switches, fat interfaces & oversized monolith files | **Done** | Split `app.go` into 5 files (`a38469a`), added `backendProvider` registry (`b4d9574`) and `v1.RouteOption` (`708c1b6`), decomposed `agentos/platform.Runtime` into composable `ControlPlane`/`GovernancePlane`/`WorksetPlane`, replaced positional wiring params in `app_temporal_control.go` with deps structs, and split Top-4 oversized monoliths (`plan_workflow.go`, `agentos_plan_postgres.go`, `agentos_plan_console.go`, `agentosruntime/router.go`). |
| 5 | **Stop Reinventing Wheels**: built-in business tools (`code_interpreter`, `web_search`, `scrape_webpage`, `agent_creation_tool`), legacy floating-point prepaid billing, in-process Bifrost/MCP clients | **Done** | Deleted all built-in tools, in-process compressor/MCP/Bifrost wrapper, and legacy `credit_accounts`/`credit_ledger`/`usage_records` (`baf7eae`, **-21,244 LOC**). Added standalone **Bifrost AI Gateway** (`make compose-up-gateway`, port `8088`) + `POST/GET /v1/agentos/usage-facts` REST API (`708c1b6`, [`bifrost-llm-hub.md`](bifrost-llm-hub.md)). |
| 6 | **Native ReAct Backend (`internal/agentfw`)**: ~10k LOC duplicating LangGraph / Claude SDK / DSH | **Done** | Deleted bundled Go ReAct/orchestration framework completely (`baf7eae`); removed `AGENTOS_NATIVE_BACKEND_ENABLED` & `AGENTFW_BILLING_ENABLED` flags; `make quickstart-demo` runs against an external HTTP agent with live `kill -9` crash recovery. |
| 7 | **External Runtime Ecosystem & Host Embedding** | **Done** | Added `make quickstart-demo` (external HTTP agent + SIGKILL recovery), `make byo-agent-demo` (Python AI SOC agent), `CONTRIBUTING.md`, synced 3-language READMEs, Bifrost LLM Hub guide, External Backend HTTP/gRPC wire contract (`external-backend-contract.md`), and `agentos/temporal.OpenEmbeddedHost` Functional-Options embedding builder + `examples/embed-host-app/`. |

---

## Future Backlog (Optional Incremental Improvements)

All 7 architecture audit items are complete. Optional follow-ups when needed:
1. Activate `goagent_app` pool hooks in `internal/pkg/postgres` and `agentos/conversation` per [`rls-tenant-isolation.md`](rls-tenant-isolation.md) (moving RLS from database-proven backstop to default app role).
2. Add a thin runnable Python LangGraph or OpenAI Agents SDK example under `examples/http-backend/` alongside `python-soc-agent`.
3. Consolidate `internal/usecase/agentosplan/plan_store_memory.go` validation helpers with Postgres repository tests if memory-store drift becomes painful.
