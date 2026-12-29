# GoAgent Architecture Refactoring & P3 Platform Evolution Roadmap

> **Positioning**: GoAgent is a **Durable Multi-Runtime Agent Workload Control Plane** built on **Temporal + PostgreSQL** — serving embedded host applications (e.g. Kardcraft), AI SOC platforms, red-team automation (e.g. Artex), and enterprise middle-platforms.
>
> **Core Engineering Principles** (codified in [`CONTRIBUTING.md`](../../CONTRIBUTING.md) and [`AGENTS.md`](../../AGENTS.md)):
> - Control-plane-first, backend-agnostic; delegate LLM routing/pricing/billing and MCP proxying to standalone **[Bifrost AI Gateway](bifrost-llm-hub.md)**, authorization graphs to **[OpenFGA](openfga-authz.md)**, pure IM channel connectivity to zero-AI gateways (`Koishi` + `Satori` / `octop-gateway`), and content authoring UIs to external ops consoles via **[Content Distribution Contract](content-distribution-contract.md)**.
> - Zero database foreign keys, zero hardcoded `public.` prefixes, per-module independent embedded migrations (`schema_migrations_<module>`), and Go+CAS state machines instead of business-logic PL/pgSQL triggers.
> - Clean directory boundaries: `internal/repo/` = persistence only; outbound adapters live in `internal/adapter/`; Temporal bootstrap lives in `internal/temporal/`.

---

## Completed Foundation (P0 – P2: 7-Point Architecture Audit)

| # | Audit Finding | Status | What Landed |
| --- | --- | --- | --- |
| 1 | **Migrations**: monolithic baseline, `public.` hardcoding, single `MinSchemaVersion`, business-state-machine PL/pgSQL triggers | **Done** | 5 independent embedded modules (`control`, `governance`, `conversation`, `metering`, `rls`), per-module `schema_migrations_<module>`, zero `public.`, dynamic RLS, `agentos.CheckModules` (`f8697fe`), and business-state-machine triggers moved into Go + optimistic SQL CAS (`8aea350`). |
| 2 | **Foreign Keys**: 41 FKs incl. `audit_logs ON DELETE CASCADE` and cross-table write-lock contention | **Done** | Zero database FKs across all 5 modules, verified by `assertNoPostgresForeignKeys`; explicit transactional delete in `AgentRepo.Delete` (`f8697fe`). |
| 3 | **Directory Structure**: `internal/agentfw/` + 16k-LOC `internal/repo/` junk drawer mixing persistence with adapters/tools/LLM clients | **Done** | Deleted `internal/agentfw/` completely (Temporal bootstrap → `internal/temporal/{config,runtime}`, event ingest → `internal/usecase/eventing`), moved outbound adapters (`agentos`, `artifact`, `stream`) to `internal/adapter/`, leaving `internal/repo/` strictly for persistence (`a6b28c8`). |
| 4 | **Design Patterns**: `app.go` 1,155-LOC God file, procedural backend switches, fat interfaces & oversized monolith files | **Done** | Split `app.go` into 5 files (`a38469a`), added `backendProvider` registry (`b4d9574`) and `v1.RouteOption` (`708c1b6`), decomposed `agentos/platform.Runtime` into composable `ControlPlane`/`GovernancePlane`/`WorksetPlane`, replaced positional wiring params with deps structs, and split Top-4 oversized monoliths (`eb7f3ff`). |
| 5 | **Stop Reinventing Wheels**: built-in business tools, legacy floating-point prepaid billing, in-process Bifrost/MCP clients | **Done** | Deleted all built-in tools, in-process compressor/MCP/Bifrost wrapper, and legacy `credit_accounts`/`credit_ledger`/`usage_records` (`baf7eae`, **-21,244 LOC**). Added standalone **Bifrost AI Gateway** (`make compose-up-gateway`, port `8088`, pinned `v2.9.0`) + `POST/GET /v1/agentos/usage-facts` (`708c1b6`, `763287b`). |
| 6 | **Native ReAct Backend (`internal/agentfw`)**: ~10k LOC duplicating LangGraph / Claude SDK / DSH | **Done** | Deleted bundled Go ReAct/orchestration framework completely (`baf7eae`); removed `AGENTOS_NATIVE_BACKEND_ENABLED` & `AGENTFW_BILLING_ENABLED`; `make quickstart-demo` runs against an external HTTP agent with live `kill -9` crash recovery. |
| 7 | **External Runtime Ecosystem & Host Embedding** | **Done** | Added `make quickstart-demo`, `make byo-agent-demo`, `CONTRIBUTING.md`, synced 3-language READMEs, Bifrost LLM Hub guide, External Backend HTTP/gRPC wire contract (`external-backend-contract.md`), and `agentos/temporal.OpenEmbeddedHost` builder + `examples/embed-host-app/`. |

---

## P3 Platform Hub Evolution (Open-Source Hubs + Thin Control-Plane Glue)

> **Design rule**: Keep the stack lean (no fragmented 6-tool sprawl). External authoring consoles (Directus / NocoBase / `iflytek/skillhub` / GitOps) stay **outside** GoAgent's repository and compose files, integrating via documented contracts.

| Phase | Domain | Core Open-Source Component(s) | GoAgent Control-Plane Scope | Status |
| --- | --- | --- | --- | --- |
| **P3-1** | **Authorization Center** | **[OpenFGA](openfga-authz.md)** (CNCF, Go, ReBAC on existing Postgres) + external OIDC/JWKS | `deploy/openfga/model.fga`, `internal/authz/openfga_*` plugging directly into `agentos/core.Authorizer`, `AUTHZ_ENGINE=tenant\|openfga` (`tenant` stays zero-dependency default), `make compose-up-authz` | **Done** |
| **P3-2** | **MCP Hub** | **[Bifrost built-in MCP Gateway](mcp-hub.md)** (Phase 1, zero new infra) → optional **IBM ContextForge** at scale | Optional `migrations/catalog/` (`mcp_profiles` + dynamic RLS), OpenFGA ownership & `usable_by` enforcement, `mcp_profile_id` metadata dispatch on `POST /v1/agentos/runs`, and `POST /v1/agentos/mcp/profiles/{profile_id}/evaluate` → `GovernedAction` approval gate | **Done** |
| **P3-3** | **Skill Hub (Content Distribution + Next-Turn CoW Sync)** | **[Skill Hub](skill-hub.md)**: `agentskills` spec + `vercel-labs/skills` layout + existing Local/S3 CAS (`pkg/agpkg`, `pkg/skillsync`) + optional upstream `iflytek/skillhub` via `UpstreamSkillRegistry` | `migrations/catalog/` (`skill_packages`/`skill_versions`/`skill_bindings` + dynamic global-read/tenant-write RLS), 4-tier layered merge (`global → account → project → user`) with deterministic `skill_manifest_rev` + `If-None-Match` 304, 3-tier CoW adapters (`CoWWorkspaceAdapter`, `AtomicSymlinkAdapter`, `MemorySnapshotAdapter`), `.agpkg` AES-256-GCM/Ed25519 import, atomic rollback, and automatic Run metadata injection | **Done** |
| **P3-4** | **IM Center (Pure Channel Gateway + Governance)** | **[IM Center](im-center.md)**: `Koishi` + `Satori` (`koishijs/koishi:v1.16.0`, zero-AI visual Web UI via `make compose-up-im`) or headless `octop-gateway` | Optional `migrations/channel/` (`channel_instances`, group/DM `channel_bindings`, `channel_thread_links`, append-only immutable `channel_audit_events` + RLS), fail-closed OpenFGA `channel:invoke`/`channel:approve`, per-instance RPM rate limiting, MCP + Skill auto-enrichment, monitoring counters, and interactive IM approval card callbacks | **Done** |
| **P3-5** | **External Ops & Content Distribution Consoles** | **Not bundled** — user-maintained **Directus**, **NocoBase**, **`iflytek/skillhub`**, or **GitOps CI** | Contract-only: [Content Distribution Contract](content-distribution-contract.md) (`.agpkg` encrypted/signed bundle spec + Webhook/Import/Rollback APIs reusable across GoAgent Skill Hub, Kardcraft, and other business domains) | Contract Defined |
| **P4** | **Multi-Agent Collaboration & Temporal Durability** | **User-space only** (host apps, independent SDKs, or external `BackendRef` runtimes such as LangGraph / ADK / OpenAI Agents SDK — **not** embedded in GoAgent's kernel) | [Collaboration Patterns ADR](collaboration-patterns.md): hardened `PlanWorkflow` / `ProcessWorkflow` / `RunSupervisorWorkflow` Continue-As-New & Nexus concurrency limits (`25`) for long-running multi-agent workloads; codified user-space composition over existing `Run`, `Plan`/`PlanDeltaSpec`, `Process`, `GovernedAction`, and `BackendRef` primitives with zero kernel pattern bloat | **Done** |

---

## Incremental Backlog

1. Add a thin runnable Python LangGraph or OpenAI Agents SDK example under `examples/http-backend/` alongside `python-soc-agent`.
2. Consolidate `internal/usecase/agentosplan/plan_store_memory.go` validation helpers with Postgres repository tests if memory-store drift becomes painful.
3. Optional PgBouncer Transaction Pooling support: add `SET LOCAL` inside transaction helpers if deploying behind PgBouncer in transaction mode (see [`rls-tenant-isolation.md`](rls-tenant-isolation.md)).
