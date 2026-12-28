# Contributing to GoAgent

Thank you for contributing to **GoAgent** — an open-source **durable multi-runtime Agent Workload Control Plane** built on Temporal and PostgreSQL.

This document defines the architectural guardrails, coding standards, and review checklist that every contributor (human or AI) is expected to follow. For day-to-day commands, Makefile targets, and handler recipes, also read [AGENTS.md](AGENTS.md).

---

## 1. Architectural Guardrails (What Belongs Here — and What Does Not)

GoAgent is a **control plane**, not an all-in-one AI monolith. Before adding a package, table, or dependency, check these boundaries:

1. **Control-plane-first, backend-agnostic.**
   - GoAgent owns durable run/plan lifecycles, crash recovery, governed action approvals, multi-tenant isolation, streaming/event projection, and tamper-evident audit trails.
   - Domain agent logic (ReAct loops, LangGraph graphs, AI SOC playbooks, red-team pipelines, flashcard crafting flows) lives in external **backends** (`http`, `grpc`, `dsh`, `temporal-external`) wired under `internal/adapter/agentos/`.
   - Pure control-plane deployments must boot cleanly with **no native LLM YAML, no Redis, no Centrifugo, and no NATS**.
2. **Do not reinvent mature components.**
   - **LLM routing, model price tables, rate limiting, and billing engines**: delegate to **Bifrost** (or another gateway / host finance system). GoAgent records immutable usage facts (`usage_facts` in the `metering` module) and exposes thin ports — do not expand legacy prepaid balance logic or embed static provider price sheets in core control-plane code.
   - **Code execution sandboxes**: delegate to external runtimes or environment providers behind `EnvironmentManifest` / backend contracts. Never add stubbed or half-baked in-process sandboxes.
   - **Agent authoring IDEs / low-code canvases**: out of scope.
3. **Engine neutrality of `agentos/*`.**
   - Public packages (`agentos/core`, `agentos/control`, `agentos/process`, `agentos/stream`, `agentos/platform`, `agentos/conversation`) must never import `agentos/temporal` or `internal/*`.
   - `agentos/control` and `agentos/process` never import each other.
   - Enforced in CI by `make check-import-boundary`.

---

## 2. Database & Migration Standards

GoAgent is designed to run both standalone and embedded inside host products (sharing a PostgreSQL cluster or database under a custom `search_path`). Every schema change must obey these rules:

1. **Zero database foreign keys (`REFERENCES`).**
   - Foreign keys cause parent-row `FOR KEY SHARE` lock contention under high-concurrency writes, couple independent domain modules, and block archival or selective table rebuilds.
   - Enforce referential and tenant invariants in repository transactions, `CHECK` constraints, append-only triggers, and fail-closed RLS. When a write or delete spans related tables, execute both explicitly inside one transaction.
   - Enforced by `assertNoPostgresForeignKeys` in `make postgres-integration-test`.
2. **Zero hardcoded `public.` schema prefixes.**
   - All DDL, functions, triggers, indexes, and RLS scripts must resolve against `current_schema()` so host apps can install GoAgent tables into any schema via `search_path`.
3. **Per-module independent embedded migrations (`migrations/<module>/`).**
   - Migrations are organized into seven independent modules embedded via `migrations/embed.go`:
     - `control` — runs, attempts, commands, plans, events, artifacts, audits
     - `governance` — processes, ledger, governed actions, worksets, tool idempotency
     - `conversation` — threads, conversation runs, messages, outbox
     - `metering` — immutable `usage_facts`
     - `catalog` — MCP Hub profiles (`mcp_profiles`) and 4-tier Skill Hub (`skill_packages`, `skill_versions`, `skill_bindings`)
     - `channel` — IM Center instances, group/DM bindings, thread links, immutable `channel_audit_events`
     - `rls` — dynamic fail-closed InitPlan RLS policies applied only to whichever tenant tables exist in `current_schema()`
   - Each module tracks its own version table (`schema_migrations_<module>`). Create new pairs with `MIGRATE_MODULE=<module> make migrate-create <name>`.
   - Adding a migration to a module requires:
     - a lossless `.down.sql` that passes `make migration-drill`,
     - updating that module's entry in `agentos.ModuleMinVersions()` (verified by `TestMinSchemaVersionMatchesNewestMigration`),
     - adding any new tenant-keyed table (`account_id`) to `migrations/rls/` in the same PR.
4. **SQL-first via `sqlc` only.**
   - Every persistent query lives in `internal/repo/persistent/queries/*.sql` and compiles via `make sqlc`. No ORM, no query builders, and no string-concatenated SQL in production code.

---

## 3. Code Modularity & Design Patterns

1. **Keep files focused and cohesive.**
   - Aim for **<= 500 lines** per new production Go file (excluding generated files and table-driven tests).
   - Never add unrelated responsibilities to existing large files; decompose along domain aggregates or cohesive lifecycle stages (for example, separating infrastructure, HTTP wiring, Temporal control wiring, and backend registration rather than growing a monolithic `app.go`).
2. **Prefer clean composition patterns over branching monoliths.**
   - **Ports & Adapters (Hexagonal)**: use cases depend on narrow interfaces (`internal/usecase/contracts.go`, `agentos/*`); concrete Temporal, Postgres, Redis, HTTP, and gRPC adapters live at the edges.
   - **Registry / Factory**: register pluggable runtimes, backends, and middleware via structured providers rather than duplicating switch/if chains in wiring code.
   - **Functional Options** for public constructors (`agentos/*`, `pkg/*`) so host embeddings stay readable and backward-compatible.
   - **Zero package-level mutable state**: pass all dependencies through constructors; wire once at process startup.
3. **Sentinel-first error handling.**
   - Declare domain errors as exported sentinels (`agentos/core` or `internal/entity/errors.go`), wrap with context (`fmt.Errorf("%w: ...", ErrX)`), and match with `errors.Is`. Never leak internal errors or stack traces across REST responses.
4. **Strict tenant and security discipline.**
   - HTTP handlers never trust a client-supplied `account_id` from body, query, or path — always resolve tenant identity from the authenticated principal via `tenantFromRequest`.
   - Temporal workflows under `agentos/temporal/*_workflow.go` and `agentos/temporal/run_supervisor.go` must remain deterministic (no wall-clock `time.Now`, no `rand`, no network/DB/env access; guarded by `make check-workflow-determinism`).
5. **Testing expectations.**
   - Unit tests are table-driven, call `t.Parallel()`, and pass under `-race` (`make test`).
   - Persistence or migration changes must be verified against real Postgres with `make migration-drill` and `make postgres-integration-test`.

---

## 4. Public API, Docs, and Pull Request Checklist

Before opening or merging a pull request:

- [ ] **Run everything through `Makefile`** (`make pre-commit` runs formatting, linting, import-boundary, determinism, docs, sqlc, API surface, and race unit tests).
- [ ] **Never hand-edit generated files**:
  - `internal/repo/persistent/sqlcgen/` → `make sqlc`
  - `docs/swagger.*`, `docs/docs.go` → `make swag-v1`
  - `docs/schemas/*.schema.json` → `make agentos-plan-schema`
  - `docs/api-surface/*.txt` → `make api-surface`
  - `internal/usecase/mocks_*_test.go` → `make mock`
- [ ] **Public `agentos/*` changes**: regenerate `docs/api-surface/` via `make api-surface` and add an entry under `## [Unreleased]` in [CHANGELOG.md](CHANGELOG.md).
- [ ] **README parity**: when updating user-facing behavior, commands, or architecture in [README.md](README.md), update [README_CN.md](README_CN.md) and [README_RU.md](README_RU.md) in the same PR with matching section structure.
- [ ] **Never touch `archive/`**: it is frozen reference material.
