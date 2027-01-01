# Changelog

All notable changes to GoAgent are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow the policy in
[`docs/versioning.md`](docs/versioning.md).

The repository developed without tags before this release; that alpha history is not a contract.
Versioned releases start at **v0.1.0**, which is the first state consumers can pin.

## [Unreleased]

### Added

- **Official Temporal cluster bootstrap CLI (`cmd/agentos-temporal-init`) & library (`agentos/temporal.BootstrapTemporal`)**:
  - Idempotently creates the Temporal namespace, registers canonical `goagent.*` search attributes from `search_attributes.go`, and configures the AgentOS Nexus endpoint without shell-script duplication across host repositories.
- **Native Agent Protocol v2 HTTP+SSE Backend (`agentos/control.BackendKindAgentProtocol`)**:
  - Plugs any Agent Protocol v2 server (e.g. LangGraph / DeepAgents servers) directly into GoAgent via `AgentProtocolBackendConfig` and `WithEmbedAgentProtocolBackend`, streaming token/tool events onto the AgentOS bus via `pkg/sse` and `PublishWriter`, with `since` cursor reconnects, HITL `input.requested` / `input.respond`, steer, and cancellation support.

## [v0.1.0] — 2026-12-28

First versioned release of **GoAgent** as a durable, multi-runtime **AgentOS Control Plane** built
on Temporal and PostgreSQL.

### Added

- **Engine-neutral public AgentOS contracts (`agentos/*`)**:
  - `agentos/core`, `agentos/control`, `agentos/process`, `agentos/platform`,
    `agentos/conversation`, `agentos/stream`, `agentos/nexusapi`, and `agentos/temporal`.
  - Composable sub-plane interfaces (`agentos/platform.ControlPlane`, `GovernancePlane`,
    `WorksetPlane`) and one-call Functional-Options Go host embedding via
    `agentos/temporal.OpenEmbeddedHost` (`WithEmbed*` options, custom Postgres `search_path`,
    and selective database modules; runnable demo in `examples/embed-host-app/`).
- **Durable multi-backend execution & plans**:
  - Backend-agnostic routing over pluggable external runtimes (`http`, `grpc`, `dsh`,
    `temporal-external`) via [`docs/architecture/external-backend-contract.md`](docs/architecture/external-backend-contract.md),
    with explicit capability gating (`ErrUnsupportedByBackend` → HTTP 501) and `SupervisedBackend`
    capability forwarding.
  - Durable run attempts, control commands, cancel gates, and dispatch-intent outbox.
  - Durable `RunPlan` DAG execution with runtime `PlanDeltaSpec` expansion, fan-in joins
    (`all` / `any` / `first`), token & cent budget axes, pinned `EnvironmentManifest` admission
    with canonical fingerprints and fail-closed `EvidenceKind` readiness verification, and
    topology-aware `PlanApprovalGate`s.
  - Hardened Temporal durability across `PlanWorkflow`, `ProcessWorkflow`, and
    `RunSupervisorWorkflow`: safepoint-gated Continue-As-New (never canceling in-flight Nexus
    runs), `GetContinueAsNewSuggested()` byte-size checks, Nexus parallelism cap (`25`),
    zero-loss signal draining before Continue-As-New, and bounded-history supervision for
    multi-day runs.
- **Governed actions, ledger, worksets & event backbone**:
  - Atomic optimistic-CAS state machine for `GovernedAction` (`dry-run → risk → approve →
    execute → cancel/compensate`), DB wall-clock approval deadlines, separation of duties
    (`action:approve` / `action:write`, requester cannot self-approve), and versioned
    call-content digest binding.
  - Hash-chained tamper-evident `Ledger`, bounded `Workset` batching, `ResourceProjection`, and
    claim-check offloading for oversized fact-log bodies (`NATS JetStream` outbox).
- **Opt-in Platform Hubs (P3)**:
  - **Authorization Center (P3-1)**: OpenFGA ReBAC engine (`AUTHZ_ENGINE=tenant|openfga`,
    `deploy/openfga/model.{fga,json}`, `cmd/agentos-authz` bootstrap CLI, `make compose-up-authz`;
    [`docs/architecture/openfga-authz.md`](docs/architecture/openfga-authz.md)).
  - **LLM Metering & MCP Hub (P3-2)**: standalone Bifrost AI/MCP Gateway profile
    (`make compose-up-gateway`), immutable nanoUSD `usage_facts` (`/v1/agentos/usage-facts`),
    tenant-scoped `/v1/agentos/mcp/profiles`, `mcp_profile_id` run-dispatch injection, and
    high-risk MCP tool evaluation → `GovernedAction` approval gate
    ([`docs/architecture/bifrost-llm-hub.md`](docs/architecture/bifrost-llm-hub.md),
    [`docs/architecture/mcp-hub.md`](docs/architecture/mcp-hub.md)).
  - **Skill Hub (P3-3)**: 4-tier layered resolution (`global → account → project → user`) with
    deterministic `skill_manifest_rev` + `If-None-Match` 304, AES-256-GCM/Ed25519 `.agpkg` v1
    codec (`pkg/agpkg`, `cmd/agentos-pack`), 3-tier Copy-on-Write sync adapters (`pkg/skillsync`),
    and atomic rollback ([`docs/architecture/skill-hub.md`](docs/architecture/skill-hub.md)).
  - **IM Center (P3-4)**: pure-channel gateway governance (`Koishi + Satori` via
    `make compose-up-im`, `examples/im-bridge/`), group/DM bindings, Valkey/Redis rate limiting,
    interactive approval card callbacks, and immutable `channel_audit_events`
    ([`docs/architecture/im-center.md`](docs/architecture/im-center.md)).

### Security & Multi-Tenancy

- **7 independent, zero-FK, schema-agnostic embedded migration modules** (`migrations/control`,
  `governance`, `conversation`, `metering`, `catalog`, `channel`, `rls`), each with its own
  `schema_migrations_<module>` version table, lossless down migrations verified by
  `make migration-drill`, and schema checks via `agentos.CheckModules` / `agentos.ModuleMinVersions`.
- **Full-table zero-join InitPlan PostgreSQL RLS**: denormalized `account_id` across tenant child
  and outbox tables, fail-closed `(SELECT current_setting('app.account_id', true))` policies with
  restricted `goagent_app` role, `pgxpool` `PrepareConn`/`AfterRelease` session hooks across HTTP
  auth, conversation (`convsql`), background loops, and Temporal `workflow.ContextPropagator`
  ([`docs/architecture/rls-tenant-isolation.md`](docs/architecture/rls-tenant-isolation.md)).
- **100% `sqlc` persistence**: migrated all remaining raw SQL (including all 34 queries in
  `agentos/conversation`) to type-safe `sqlc` bindings.

### Architecture, Developer Experience & Quality

- **User-space collaboration patterns ADR** ([`docs/architecture/collaboration-patterns.md`](docs/architecture/collaboration-patterns.md)):
  codified that multi-agent collaboration patterns stay in user space (host apps, SDKs, or
  external `BackendRef` runtimes) composed over GoAgent's control-plane primitives rather than
  being embedded into the kernel.
- **Clean boundaries & value composition**: separated `internal/repo/` (persistence only),
  `internal/adapter/` (outbound adapters), and `internal/temporal/` (worker bootstrap); extracted
  `agentos/temporal.BackboneConfig` and `ExternalBackendsConfig` embedded by value into
  `RuntimeConfig`/`WorkerConfig`; embedded `PlanStreamScope` in `PlanEventScope` with
  `PlanDebugTraceScope = PlanEventScope`; eliminated boolean flag parameters across internal APIs.
- **Zero-dependency onboarding & CI gates**:
  - `make quickstart-demo` (real `kill -9` crash-recovery + approval demo on Postgres + Temporal
    only), `make byo-agent-demo` (external Python AI SOC agent), `make compose-up-full` (Valkey 8,
    Temporal UI, Bifrost, OpenFGA, Koishi), and curated [`examples/README.md`](examples/README.md).
  - Public API-surface gate (`make api-surface` / `make check-api-surface`), import-boundary guard
    (`make check-import-boundary`), Temporal determinism guard (`make check-workflow-determinism`),
    plan JSON Schema gate (`make check-agentos-plan-schema`), doc verification (`make check-docs`),
    and synced 3-language READMEs (`README.md`, `README_CN.md`, `README_RU.md`).

### Removed

- Retired the bundled Go ReAct/step-queue native engine (`internal/agentfw/orchestration`,
  `team`, `agent`, `tool`, 4 idle native Temporal task queues, and legacy native examples under
  `examples/`), built-in business tools, legacy floating-point prepaid billing
  (`credit_accounts`, `credit_ledger`, `usage_records`, `AGENTFW_BILLING_ENABLED`), legacy
  `/v1/templates`, `pkg/grpcserver`, and unused `mock-llm` / `AgentRepo` artifacts.
