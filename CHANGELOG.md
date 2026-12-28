# Changelog

All notable changes to GoAgent are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow the policy in
[`docs/versioning.md`](docs/versioning.md).

The repository developed without tags before this file existed; that history is the alpha period
and is not a contract. Versioned releases start at **v0.1.0**.

## [Unreleased]

### Platform Hubs (P3-1 Authorization Center, P3-2 MCP Hub, P3-3 Skill Hub & P3-4 IM Center)

- Added the optional **`migrations/catalog/`** (`migrations.ModuleCatalog`) and **`migrations/channel/`** (`migrations.ModuleChannel`) database modules (zero FKs, zero `public.`, dynamic RLS via `migrations/rls/`) and updated `agentos.ModuleMinVersions()` accordingly.
- Added the **OpenFGA Authorization Center** (`AUTHZ_ENGINE=tenant|openfga`, `deploy/openfga/model.{fga,json}`, `scripts/openfga/bootstrap.sh`, `make compose-up-authz`, and `internal/authz/openfga_*`) plugging into `agentos/core.Authorizer` with fail-closed semantics.
- Added the **MCP Hub control-plane surface** (`/v1/agentos/mcp/profiles`, `mcp_profile_id` run-dispatch injection into `RunSpec.Metadata`, automatic OpenFGA tuple sync, and high-risk tool policy evaluation → `GovernedAction` approval gate) backed by standalone Bifrost MCP Gateway or ContextForge (`docs/architecture/mcp-hub.md`).
- Added the **Skill Hub content distribution & next-turn CoW sync subsystem** (`pkg/agpkg` v1 AES-256-GCM/Ed25519 bundle codec, `pkg/skillsync` 3-tier Copy-on-Write adapters, `internal/usecase/skill` 4-tier `global→account→project→user` merge + deterministic `skill_manifest_rev` + `UpstreamSkillRegistry` port, `/v1/agentos/catalog/skills/*` REST endpoints with `If-None-Match` 304 and immutable blob downloads, and automatic `RunSpec.Metadata` injection; see `docs/architecture/skill-hub.md`).
- Added the **IM Center governance plane & pure-channel gateway profile** (`deploy/koishi/koishi.yml`, `make compose-up-im` with pinned `koishijs/koishi:v1.16.0` and zero AI plugins, `migrations/channel/` with append-only immutable `channel_audit_events`, `/v1/agentos/channels/*` for bot instances, fine-grained group/DM bindings, fail-closed OpenFGA + allowlist + RPM rate-limited inbound routing with MCP/Skill auto-enrichment, interactive IM approval card callbacks, and audit monitoring reports; see `docs/architecture/im-center.md`).

### Schema, control-plane modularity, and BYO-runtime fixes

- Rewrote `migrations/` into five independent, schema-agnostic (zero `public.`
  hardcoding), foreign-key-free embedded domain modules (`migrations/control`,
  `migrations/governance`, `migrations/conversation`, `migrations/metering`,
  `migrations/rls`), each with its own `schema_migrations_<module>` version
  table (`migrations/embed.go`). Host applications can install, roll back, and
  verify only the modules they embed via `cmd/agentos-migrate --modules` /
  `AGENTOS_MIGRATION_MODULES`, `agentos.CheckModules`, `agentos.CheckModuleSchema`,
  and `agentos.ModuleMinVersions`. Updated `agentos.MinSchemaVersion` to
  `20261209000001`.
- Fixed `SupervisedBackend` to forward `Capabilities()` from wrapped external
  backends (`http`, `grpc`, `dsh`) so router signal/control gates evaluate the
  actual backend capabilities instead of rejecting with HTTP 501.
- Removed the bundled Go ReAct/orchestration native backend (`internal/agentfw/orchestration`,
  `team`, `agent`, `tool`), built-in business tools (`internal/repo/toolkit`),
  in-process compressor/MCP/Bifrost runner (`internal/repo/compressor`, `mcp`,
  `webapi`), and legacy floating-point prepaid billing (`credit_accounts`,
  `credit_ledger`, `usage_records`, `AGENTFW_BILLING_ENABLED`). GoAgent is now
  a pure multi-runtime Agent Workload Control Plane; `migrations/metering/`
  retains only immutable `usage_facts`, and `agentos/temporal.WorkerKit` /
  `WorkerConfig` / `WorkerSet` focus exclusively on control-plane workloads
  (`Plan`, `Process`, `RunSupervisor`).
- Made `REDIS_URL` optional (in-process event dedupe fallback) and split
  `internal/app/app.go` into focused wiring modules.
- Removed the 4 idle legacy native-loop Temporal task queues (`NativeControl`,
  `NativeLLM`, `NativeTool`, `Stream`) from `agentos/temporal.TaskQueues` and
  `internal/temporal/config`, keeping only the 5 active control-plane queues
  (`PlanControl`, `PlanActivity`, `ProcessControl`, `ProcessActivity`, `Nexus`).
- Retired the legacy `/v1/templates` native-orchestration YAML template route
  (`internal/usecase/template`, `internal/usecase/loader`, `entity/{team,step,step_mutation,workflow_template}.go`).
- Hardened `PlanWorkflow`, `ProcessWorkflow`, and `RunSupervisorWorkflow`
  Continue-As-New and Temporal Nexus limits: prevented `PlanWorkflow` from
  canceling in-flight Nexus node runs on Continue-As-New, added
  `GetContinueAsNewSuggested()` byte-size checks across all three workflows,
  capped Nexus-backed plan parallelism at `25` (below Temporal's 30 in-flight
  Nexus Operations ceiling), drained buffered signals/controls before
  `ProcessWorkflow` Continue-As-New, and added version-gated bounded-history
  Continue-As-New to `RunSupervisorWorkflow` for multi-day external runs.
- Documented the accepted ADR [`docs/architecture/collaboration-patterns.md`](docs/architecture/collaboration-patterns.md)
  establishing that multi-agent collaboration patterns stay in user space (host
  applications, standalone SDKs, or external `BackendRef` runtimes) composed over
  GoAgent's existing control-plane primitives rather than being embedded into
  the kernel.
- Composed shared struct definitions by value (zero extra allocation and
  unchanged JSON wire format): extracted `agentos/temporal.BackboneConfig` and
  `ExternalBackendsConfig` embedded into `RuntimeConfig` and `WorkerConfig`;
  embedded `PlanStreamScope` inside `agentos/control.PlanEventScope` and aliased
  `PlanDebugTraceScope = PlanEventScope`; deduplicated internal `AuditRecord` /
  `AuditAction` / `PlanIdempotencyRef`, Nexus/plan activity inputs, memory-store
  tenant idempotency keys, `ChannelBinding`, and plan console view structs.
- Completed full-table PostgreSQL RLS coverage (`migrations/{control,conversation,rls}/20261227000001_*`):
  denormalized `account_id` onto all 7 active tenant child/outbox tables (zero
  parent-table `EXISTS` joins), upgraded all policies to InitPlan-cached
  `(SELECT current_setting(...))`, and added Shared Table policies for global
  catalogs (`agentos_capabilities`, `agentos_artifact_schemas`).
- Added fail-closed Postgres RLS runtime propagation across HTTP auth
  (`internal/controller/restapi/middleware`), `internal/pkg/postgres`,
  `agentos/conversation` (via package-private `sqlc` bindings), platform
  background loops, and a Temporal `workflow.ContextPropagator`
  (`internal/temporal/runtime.NewTenantRLSPropagator`).
- Added pluggable external backend providers (`agentos/temporal/backend_providers.go`).
- Added composable sub-plane interfaces (`agentos/platform.ControlPlane`,
  `GovernancePlane`, `WorksetPlane`), the Functional-Options Go host embedding
  builder (`agentos/temporal.OpenEmbeddedHost` + `WithEmbed*` options),
  runnable `examples/embed-host-app/`, and `docs/architecture/external-backend-contract.md`.
- Added standalone Bifrost AI Gateway compose profile (`make compose-up-gateway`),
  `POST/GET /v1/agentos/usage-facts`, and `docs/architecture/bifrost-llm-hub.md`.
- Added `make quickstart-demo` (5-minute Postgres+Temporal `kill -9` crash
  recovery + approval demo against an external HTTP agent) and `make byo-agent-demo`
  (pure-Python external AI SOC agent over HTTP backend).

### Environment admission safety

- REST run submissions now preserve the optional environment manifest instead
  of silently discarding it. Invalid environment declarations map to HTTP 400;
  generated API documentation includes the environment contract.

- Readiness now fails closed for malformed fingerprints, self-reported
  evidence and empty/optional-only check sets. A provider must still verify
  identity, configuration and the complete expected check definition.
- Manifest fingerprints use escaped, versioned JSON rather than ambiguous
  newline-separated fields; invalid manifests have no fingerprint. Existing
  version-1 readiness proofs must be reissued, not silently trusted.

### Governed action state transitions

- Approval, dry-run, completion, cancellation and expiry now compare the
  complete prior status atomically. PostgreSQL claims and projection updates
  commit together; stale updates roll back their claim. Approval deadlines
  use database wall time after acquiring the action row lock, never a
  client-supplied decision timestamp. Terminal actions cannot be revived.
  This protects state transitions, not concurrent external execution ownership.

### Immutable usage evidence foundation

- Added opt-in append-only PostgreSQL usage facts with tenant RLS, exact
  integer nanoUSD amounts, raw provider JSON bytes and explicit priced versus
  unpriced evidence. Known zero cost is distinct from absent pricing. Fact
  identity is account-scoped and binds all content; concurrent identical
  submissions converge without checking or debiting a balance.
- Migration `20261106135510` adds the evidence table only; legacy floating-point
  billing and Temporal payloads are unchanged. Gateway metering, settlement
  reconciliation and budget reservations are not yet wired to this foundation.

### Tool execution safety

- Native tool calls now conservatively declare possible side effects because
  registration does not carry a trusted read-only declaration. They no longer
  bypass the pipeline's no-automatic-retry rule through an omitted flag.

- Governed tool approvals bind the JSON-encoded arguments, tool name,
  tenant, run/call identity and side-effect declaration to a versioned digest.
  Reusing an approval with changed content fails before execution. Unsupported
  JSON values fail before filing an action. Existing approvals without this
  binding must be re-requested; they are not silently upgraded. This does not
  yet bind an immutable tool implementation version or claim execution ownership.

- Tool execution now uses the same resolved call-level policy for admission,
  retries, timeout, and result-cache reads/writes. Name-only policy lookups no
  longer override a call-aware resolver after admission.
- Calls marked `SideEffecting` execute at most once per pipeline invocation,
  even when retries and result caching are configured. A failed remote write
  may already have taken effect; a local result cache is not remote
  idempotency. This does not prevent duplicate concurrent invocations or
  re-execution after a lost result, and does not implement execution fencing.

### Added

- Environment contracts for the Substrate/env path (`docs/architecture/
  environment-contract.md`): `RunSpec.Environment` optionally declares a
  pinned `EnvironmentManifest` — the joint version manifest (image digest,
  template UID+version, golden tag, runtime, volume layout, preparation
  version, policy reference). Only a digest is a version; acceptance
  refuses unpinned declarations before any dispatch or outbox row exists.
  `EnvironmentManifest.Fingerprint` binds readiness proofs to a manifest
  version with a canonical encoding. `EnvironmentLease` records one
  attempt's environment: provider ref, actor namespace/name plus the
  server-side UID that makes a same-named recreated actor a different
  resource, and the fingerprint accepted against.
  `EnvironmentReadiness` carries real check outcomes with an evidence kind
  — `verified` (observed by the platform) vs `self-reported` (the
  provider's assertion, recorded as such, never presented as proven); a
  verified record with a failed required check is refused as a
  contradiction.

- The backend conformance suite now locks the negative protocol every
  dispatch reconciliation depends on. `BackendConformanceCase` declares the
  backend's `NegativeTrust`: a definitive backend (an in-process registry,
  a stable workflow id — dsh, temporal-external, native) must answer a
  never-started run's status with `ErrRunNotFound`; a conservative one
  (http, grpc) must not claim it — an unverified absence would make the
  probe re-arm a dispatch on a lie. Fabricating a status for a run that was
  never started is forbidden for everyone. The test remotes behind the
  http, grpc, and temporal-external suites answer not-found honestly now,
  so the contract is exercised against the real mapping paths, and the
  native suite declares the definitive trust its executor contract
  specifies.

- Accepted runs are re-driven, not stranded: run acceptance now writes a
  durable dispatch intent (the `run_dispatch_outbox` row carries the full
  spec), the dispatch that settles drops it, and a relay — hosted by the
  AgentOS runtime and always on — re-drives whatever remains: the crash
  window between acceptance and dispatch, and dispatches that left an
  unknown attempt. Redrive goes through `Start`, so the attempt protocol
  single-writes the dispatch and the cancel gate keeps an applied
  withdrawal respected; a failing redrive is parked behind a backoff that
  starts at the dispatch lease (an unknown attempt may not be probed
  inside it) and caps at 10 minutes, with attempts and last_error recorded
  on the row — an ailing acceptance stays visible instead of being
  dead-lettered away. Claiming follows the run event outbox's discipline
  (FOR UPDATE SKIP LOCKED + lease), so two relays never re-drive the same
  acceptance. New `WithRunDispatches` runtime option; the Postgres factory
  is wired by default. `agentos.MinSchemaVersion` names the new
  `20261101200000_run_dispatch_outbox` migration (tenant RLS included).

- Dispatch respects a recorded cancel: a run whose cancel command was
  delivered to its owner is not dispatched — a fresh claim is released as a
  definitive non-dispatch and Start answers a canceled status with the
  reason; a re-arm whose predecessor the backend definitively reported
  absent dispatches nothing and keeps the absence fact. An unsettled
  attempt is reconciled, never gated over — it may be running with the
  cancel still in flight, and only the backend's own answer may say
  otherwise. The gate is the observation for a delivered cancel: the
  command settles to `effect_observed` instead of dangling. An
  accepted-but-undelivered cancel does not gate: dispatch proceeds and the
  delivery path races it normally.

- Control intents are durable commands with observable phases. `POST
  /v1/agentos/runs/{run_id}/control` now answers 202 with the command record
  it accepted — operation, state, times — and `GET
  /v1/agentos/runs/{run_id}/commands` lists them oldest-first. States are
  facts, not optimism: `accepted` (the intent is recorded before anything is
  handed over), `delivered` (the run's owner took the handoff — a request
  taken, not an effect), `effect_observed` (only the backend's observable
  state settles it: a delivered cancel whose run reads canceled), plus
  `unsupported` (capability refusal, recorded with its reason) and `failed`
  (handoff failure). Resume's effect is not independently observable, so
  delivered resumes stay delivered — the honest state, not a missing one.
  A keyed re-submission converges on its command instead of re-signaling; a
  command accepted but never delivered (a crash between acceptance and
  handoff) is delivered on re-submission. Effect observation rides the
  status read: a settlement that cannot be recorded fails the read so the
  next one retries it, the same contract the status milestones follow. This
  is the Command half of the architecture document's identity model (§3,
  §4.1–4.3): the database owns acceptance, the backend owns the effect, and
  nothing in between may fake either. `agentos.Runtime` gains
  `GetRunCommands`; `Control` returns the command
  (`*agentos.RunCommand`). `agentos.MinSchemaVersion` names the new
  `20261101100001_run_commands` migration (guarded state transitions, a
  partial unique idempotency claim, tenant RLS).

- `GET /v1/agentos/runs/{run_id}/attempts` exposes a run's dispatch record:
  one entry per actual dispatch, oldest first — the backend called, the
  dispatch state the platform proved (dispatching / started / unknown /
  failed), and the backend's task id and receipt time when they exist. The
  read is ownership-checked like every by-id run read (the account half comes
  from the credential), and `agentos.Runtime` gains `GetRunAttempts` for
  embedders. A start whose dispatch outcome is unresolved answers HTTP 409
  (`ErrAttemptDispatchUnknown`) instead of a generic 500 — the caller can
  distinguish "certainly not started" from "unknown, do not re-send". The
  native backend now maps Temporal's NotFound on its deterministic workflow
  id to `ErrRunNotFound`, so native dispatches reconcile the same way DSH and
  temporal_external ones do.

- Run dispatches are recorded as attempts before the remote call is made. The
  new `run_attempts` table (and `agentosruntime.RunAttemptStore`, with a
  Postgres store and an in-process one) holds one row per actual dispatch:
  `dispatching` while the intent stands alone, `started` once the backend
  acknowledged it, `unknown` when the response was lost, `failed` when the
  backend definitively refused before execution. The attempt id is derived
  from the run id (`<run>:a<n>`), so a replay of the same logical dispatch —
  worker crash, activity retry, Temporal replay — converges on the same
  attempt instead of silently starting a second remote execution. That is the
  `Run`/`Attempt` separation the architecture document's §3.2 requires, and
  the gap the review's lost-receipt case named: the control plane used to
  re-dispatch a run whose start response it never received.
  The protocol on a returning start: an attempt recorded `started` answers
  from the backend, never from a second dispatch; an attempt recorded
  `dispatching`/`unknown` is probed against the backend — a run the backend
  locates is settled `started` with the receipt the lost response never
  delivered, the backend's own definitive `ErrRunNotFound` (past a two-minute
  dispatch lease) re-arms and re-dispatches the same attempt, and anything
  else returns `ErrAttemptDispatchUnknown` — an explicit unknown that is never
  a blind re-send. Only backends whose negative is trustworthy wrap
  `ErrRunNotFound`: the DSH backend (runs live in its own registry) and the
  temporal_external backend (Temporal's NotFound for a stable workflow id);
  the HTTP/gRPC and native backends leave an unresolved outcome unknown until
  a later slice wires their own negatives. Settlements are idempotent facts:
  re-recording a receipt or a failure stands as a no-op, contradictions are
  refused by the state guard on the write itself.

- Usage settlements are atomic and idempotent. `BillingRepo.SettleUsage` claims
  the settlement key, decrements the balance, and writes the usage record in
  one Postgres transaction — or none of the three. The claim runs first, so
  only the transaction that inserts the ledger row may move the balance: a
  replay of the same settlement (same key, same content digest) converges on
  the recorded movement and charges nothing, while the same key with different
  content is refused as `ErrSettlementConflict` (the recorded movement stands).
  An insufficient balance rolls the claim back, so a retry after a top-up
  settles under the same key. The settlement key is the LLM call's logical
  identity — run, continuation generation, round — carried in the activity
  input, so worker crashes and activity retries converge instead of
  double-charging; the usage record written in the same transaction carries
  the key and the run id, making every bill traceable from ledger to run.
  Top-ups gained the same transactionality (balance and ledger row move
  together). Proven by `TestBillingSettlementContract` under
  `make postgres-integration-test`: one hundred concurrent replays of one
  settlement produce exactly one ledger row, one deduction, and one usage
  record.

- Usage the billing path cannot price is now an explicit error instead of a
  free settlement. `DeductUsage` settles `ErrUnpricedUsage` when neither the
  gateway-reported cost nor a calculator yields a price — pricing failure was
  previously swallowed into a zero-cost success, dressing real provider
  charges up as free.

- `ToolRegistry.Unregister` removes a tool by name — the ownership/rollback
  primitive registration was missing: a JIT batch that fails partway removes
  exactly what it added, and a removed MCP server takes its tools out of the
  executor's registry instead of leaving dispatchable names behind.

### Fixed

- `mcp.Manager.SetRegistry` never assigned the registry field, so tools
  discovered on a JIT connect were advertised to the model but never
  registered with the executor — the model could call tools the pipeline
  could not dispatch, and every registration error was silently discarded
  (`_ = err`). The binding now registers discovered tools, surfaces
  registration errors instead of swallowing them, and a bare tool name
  claimed by another server or by an already-registered tool fails the
  connect naming the tool (`ErrMCPToolNameConflict`) instead of first-wins —
  the discovery map and the executor's registry agree on every name or the
  server is refused.

- The tenant-RLS migration's cluster-global role creation raced its
  check-then-create when two databases migrated concurrently (parallel test
  suites, parallel restores): `CREATE ROLE goagent_app` is now serialized by
  an advisory lock across the cluster.

### Changed

- `repo.CreditManager` settles usage through `SettleUsage` (claim + balance +
  usage record in one transaction); the separate `Deduct` and
  `UsageRecordRepo.CreateUsageRecord` paths are gone — a usage charge now has
  exactly one write path. `billing.New` takes the credit manager and an
  optional cost calculator.

- `agentosruntime.NewRouter` requires a run attempt store, and
  `temporal.NewRuntime` builds the Postgres one by default (`WithRunAttempts`
  overrides it). `agentos/control` gains the `RunAttempt` type and
  `AttemptIDForRun`; `agentos/core` gains `ErrRunNotFound` (a backend's
  definitive "no such run", the negative reconciliation relies on) and
  `ErrAttemptDispatchUnknown` (an outcome the platform refuses to guess).
  `agentos.MinSchemaVersion` names the new `20261031200001_run_attempts`
  migration (and, from the settlement change above,
  `20261031000001_billing_settlement`: nullable `idempotency_key` /
  `request_digest` on `credit_ledger` with a unique claim index;
  `settlement_key` on `usage_records`).

- The native tool pipeline can gate a tool call behind a governed action. A tool named in the new
  `AGENTFW_TOOL_GOVERNANCE_JSON` declaration files its call as a governed action (keyed on the
  call's identity, so retries converge on one action), waits for the action's approval gate before
  executing, and settles the action with the call's outcome — success, failure, or an idempotent
  replay. A call waiting for approval answers with the typed `tool.ErrGovernancePending`, which
  the agent path surfaces to the model the way every tool failure already surfaces:
  approve-then-retry, not a failed run. A tool that declares governance with no governor wired
  refuses to run rather than running ungated, and the dsh backend stays honestly outside this gate
  (it executes tools subprocess-side; GoAgent observes `tool/call`/`tool/result` only).

- A governance rule can score risk per call: `risk_level_expression` and
  `approval_required_expression` are deterministic CEL over the call (`tool`, `args`, `run`),
  exclusive with their static forms, compiled and validated at startup. The same tool can be
  critical for one argument set and routine for another; an expression that fails to evaluate
  fails the call — a risk the gate could not establish is a risk the gate does not open for.

- Oversized fact bodies are claim-checked out of the event backbone. The envelope contract gains
  `payload_ref` (mutually exclusive with `payload`, refused otherwise): with the new
  `AGENTFW_NATS_MAX_PAYLOAD` set to the broker's own ceiling, the outbox drainer stores an
  oversized fact's body in the blob store first (keyed on the fact's identity, so republishes
  converge on one object) and publishes the referencing envelope — the log's payload ceiling
  stops being a fact's size ceiling. The run projection resolves referenced bodies back through
  the same blob store; a reference a consumer cannot resolve is skipped with a warning (the log
  keeps the fact for a consumer that can), and an envelope whose skeleton alone exceeds the
  ceiling fails explicitly into the dead letter — no retry shrinks an envelope.

- Governed-action approval deadlines. `GovernedActionSpec` gains `ApprovalTimeoutSeconds`; a
  system sweep (`Runtime.ExpirePendingApprovals`, wired as an app background loop) cancels
  actions whose approval window closed — approval rejected, action canceled, deadline named in
  the reason. The sweep's store write is conditional (`UPDATE ... WHERE` still waiting past the
  deadline), so a concurrent human decision always wins; each expiry is idempotent under its
  stable transition key. Zero waits indefinitely, and the RLS activation plan's system-loop
  inventory gains this sweep.

- Plan budget accounting on the token axis, wired end to end — the first production producer of
  `RunStatus.BudgetUsage`. `PlanBudgetUsage` gains `SpentTokens` and `PlanPolicy` gains
  `TokenBudget`; either axis trips the budget guard on its own (tokens are primary: every backend
  observes them natively, while cents require a price source none exists for yet). The dsh backend
  now sums its per-LLM-call usage chunks into the run's `BudgetUsage`, and the terminal status
  preserves the total for the plan workflow, which reports it once as a budget delta. The guard
  cancels active nodes and fails the plan on either axis; metrics expose
  `agentos_plan_budget_delta_tokens` / `agentos_plan_budget_spent_tokens`; the plan console shows
  both axes. Verified against the fake-SDK harness: two usage chunks in one run surface as
  `SpentTokens: 200` on the terminal status and trip a 500-token plan budget.

### Fixed

- Governed-action transitions now honor their idempotency contract: a replay of a transition
  that already applied (same idempotency key) answers with the status it recorded instead of
  failing its own state precondition — previously `CompleteAction` replays failed with "not
  ready for execution" after the action had executed, and the other transitions had the same
  shape. Found while wiring the tool-pipeline governor, whose settle path replays
  `CompleteAction` after crashes and retries.

### Security

- Governed-action approval is no longer a read permission. The approval route now demands the
  `action:approve` authority (declared in the vocabulary since the beginning, enforced nowhere
  until now) and the dry-run/execution/cancel transitions demand `action:write`; all four used to
  authorize with `action:read`. Decisions must name their actor, and the requester of an action
  can never resolve its own gate (separation of duties, `ErrForbidden`, HTTP 403); the shared
  agentOS error mapping also learns `ErrForbidden` → 403 and `ErrUnauthenticated` → 401.

### Changed

- Optional backend operations are now capability-gated at both entry points instead of silently
  accepted. `Router.Signal`/`Router.Control` and the run supervisor's apply activities reject with
  the new `agentos.ErrUnsupportedByBackend` (HTTP 501) when the backend that owns the run did not
  declare the feature (`BackendCapabilities`); a backend that describes no capabilities supports
  nothing optional — the gate fails closed. The dsh adapter's `Signal`, which previously accepted
  and dropped every signal while callers believed delivery succeeded, now rejects with the same
  sentinel. The backend conformance harness verifies both directions: declared features must
  deliver, undeclared ones must reject.

## [v0.1.0] — 2026-10-23

First versioned state. The alpha period before this tag (365+ commits) is not a contract; this
release pins the repository as it stands — an embeddable AgentOS control plane — and lands the
ground floor the rest of the roadmap builds on: honest contributor docs, a release policy with a
public-API gate, and the database-side tenant isolation backstop.

### Added

- Versioning and public-contract policy ([`docs/versioning.md`](docs/versioning.md)): semver tags,
  this changelog, and an API-surface gate (`make api-surface` / `make check-api-surface`) that
  snapshots the exported declarations of every public `agentos/*` package under
  `docs/api-surface/` and fails CI when a change to those packages ships without an updated
  snapshot and changelog entry.
- `make check-docs` and `scripts/check_docs.sh`: CI guard that fails when `AGENTS.md` or
  `CLAUDE.md` references a repository path or `make` target that does not exist.
- Postgres row-level-security tenant backstop: `migrations/20261023000001_tenant_rls` adds
  fail-closed policies (`account_id::text = app.account_id` session GUC, or the explicit
  `app.tenant_mode = 'system'` arm for cross-tenant platform loops) plus `FORCE ROW LEVEL
  SECURITY` on all 24 tenant-keyed tables, and creates the restricted `goagent_app` role.
  `TestTenantRLSIsolation` proves, against a real restricted-role connection, that sessions
  without tenant state see nothing, tenant sessions cannot read or write across tenants
  (SQLSTATE 42501), and only the system arm spans tenants. The application DSN still runs as
  the schema owner — the activation plan and session contract live in
  [`docs/architecture/rls-tenant-isolation.md`](docs/architecture/rls-tenant-isolation.md).

### Changed

- `agentos.MinSchemaVersion` now names the RLS migration (`20261023000001`): the library
  requires the newest schema, and the schema gained a migration.
- `AGENTS.md` rewritten from the actual repository (it previously described the go-clean-template
  reference service this project grew out of, including domains, targets, and conventions that do
  not exist here). `CLAUDE.md` is now a pointer to `AGENTS.md` instead of a second stale copy.
- The *Project structure* section of all three READMEs now lists the public
  `agentos/conversation` and `agentos/stream` packages, which existed in the tree but were
  missing from the documented boundary.

### Removed

- Dead package `pkg/grpcserver` (zero importers in the live module; the reference copy remains in
  `archive/go-clean-template/`).
