# GoAgent — contributor guide

GoAgent is an **AgentOS control plane**: durable (Temporal-backed), governed, audited execution for
agent workloads that products embed. The public surface is a small set of engine-neutral Go packages
under `agentos/`; everything else is adapters and an application shell under `internal/`. Product
framing and architecture live in `README.md`, public contributor/engineering guardrails live in
`CONTRIBUTING.md`, and the active refactoring roadmap lives in `docs/architecture/refactor-roadmap.md`
— this file is the operational "how" for contributors and coding agents.

Module: `github.com/TekkenSteve/GoAgent`. Go version is declared in `go.mod` (Go 1.26).

## Commands — drive everything through the Makefile

The `Makefile` loads `.env` (falling back to `.env.example`) and exports it into every target.
`make help` lists every target. Running the underlying tool directly means running it with different
settings than CI. Use the target, not the tool.

| Task | Use this | Not this |
| --- | --- | --- |
| Create development credentials (once) | `make dev-secrets` | hand-editing `.env` |
| Start dependencies (db, redis, centrifugo, temporal) | `make compose-up` | `docker compose up` |
| Start optional platform hubs (Bifrost / OpenFGA / Koishi IM) | `make compose-up-gateway` / `make compose-up-authz` / `make compose-up-im` | — |
| Start the whole stack incl. app | `make compose-up-all` | — |
| Start everything incl. app + all platform hubs (Bifrost + OpenFGA + Koishi) | `make compose-up-full` | — |
| Integration tests (in the compose network) | `make compose-up-integration-test` | `make integration-test` — see traps |
| Mixed-backend integration suite | `make compose-up-mixed-backend-integration-test` | — |
| Tear down | `make compose-down` | — |
| Run the app locally | `make run` | `go run ./cmd/app` — the target regenerates docs and builds with `-tags migrate` |
| Unit tests | `make test` | `go test ./...` — the target adds `-race -covermode atomic` and scopes to `./agentos/... ./internal/... ./migrations/... ./pkg/...` |
| Postgres-backed persistence tests | `make postgres-integration-test` | needs `GOAGENT_POSTGRES_TEST_URL` set |
| Regenerate mocks | `make mock` | `mockgen ...` |
| Regenerate SQL bindings | `make sqlc` | hand-editing `internal/repo/persistent/sqlcgen/` |
| Verify SQL bindings are current | `make sqlc-check` | — |
| Regenerate Swagger | `make swag-v1` | `swag init` — the target fixes dirs and flags |
| Regenerate plan JSON Schemas | `make agentos-plan-schema` | — |
| Verify schemas are current | `make check-agentos-plan-schema` | — |
| Create a migration | `make migrate-create <name>` | `migrate create ...` |
| Apply migrations | `make migrate-up` | — |
| Roll back and re-apply every migration | `make migration-drill` | — (CI runs it; needs `MIGRATION_DRILL_URL`) |
| Lint | `make linter-golangci` | `golangci-lint run` |
| Format | `make format` | `gofmt` — runs `go fix`, `gofumpt`, and `gci` over this module only |
| Import-boundary guard | `make check-import-boundary` | — |
| Workflow determinism guard | `make check-workflow-determinism` | — |
| Verify contributor-doc claims | `make check-docs` | — (paths and `make` targets this file mentions must exist) |
| Public API surface gate | `make check-api-surface` | — (see "Versioning and public contracts") |
| Load/soak and security suites | `make agentfw-load-suite` / `make agentfw-security-suite` | — |
| Install tool binaries | `make bin-deps` | `go install ...` |
| Full check before pushing | `make pre-commit` | running the steps by hand |

Three traps in these targets:

- **`make integration-test` is not the one you want.** It runs `go test ./integration-test/...`
  on the host, where the suite cannot resolve the container hostnames it needs.
  `make compose-up-integration-test` is the real entry point.
- **`make migrate-create <name>` prints an error after it succeeds.** The target reads the name via
  `$(word 2,$(MAKECMDGOALS))`, so `make` then tries to build `<name>` as a target. The migration
  files are already created; ignore that line.
- **`make run` depends on `swag-v1`**, so it needs the `swag` tool. `make bin-deps` installs it.

## Repository map

```text
agentos/                  public AgentOS boundary — the only importable packages
  core/                   signals, controls, events, artifacts, tools, errors, authz port
  control/                run + plan contracts, capabilities, backend refs
  process/                resources, ledger, governed actions, batches, projections
  platform/               composition facade when an app wants both planes
  conversation/           thread → runs → messages + event stream (embeddable library)
  stream/                 streaming data-plane contracts
  nexusapi/               versioned Nexus service contract
  temporal/               the default adapter: Temporal + Postgres + Redis + artifact store
  schema.go               schema accept/check port satisfied by pgx pools, conns, and txs
internal/                 application shell — not public, not stable
  adapter/                outbound adapters: agentos backends (http/grpc/dsh/temporal), artifact store, stream buses
  app/                    wiring; cmd/app and cmd/bus-dashboard consume it
  authn/ authz/           credential verification and authorization
  controller/restapi/     HTTP transport (middleware + v1 handlers)
  entity/                 domain types and sentinel errors
  pkg/                    postgres, redis, and other app-side infrastructure
  repo/                   persistence only (sqlc-first Postgres, memory, outbox)
  temporal/               Temporal client/worker bootstrap and task-queue config
  usecase/                application use cases (incl. eventing, metering)
pkg/                      transport-agnostic infrastructure (httpserver, logger, sse, …)
cmd/                      entry points: app, agentos-migrate, agentos-plan, agentos-pack,
                          agentos-schema, agentos-audit, bus-dashboard, healthcheck
migrations/               golang-migrate pairs (see "Database and migrations")
docs/                     generated swagger + plan schemas + architecture notes (docs/architecture/)
examples/                 runnable examples; held to the public import boundary
integration-test/         compose-network integration tests (mock LLM, mock backends)
scripts/                  guard scripts (import boundary, determinism, suites, streams)
archive/                  frozen reference repositories — see below
```

## The public boundary — rules that are enforced, not aspirational

1. **`examples/` and `docs/` Go code may import only the public `agentos/*` packages.** Enforced by
   `agentos/core/import_boundary_test.go` and `scripts/check_import_boundary.sh`.
2. **Engine neutrality.** `agentos/core`, `agentos/stream`, `agentos/control`, and `agentos/process`
   must not import `agentos/temporal` or anything under `internal/`. `agentos/temporal` and the
   backend adapters are the only Temporal-aware code. Enforced by
   `agentos/core/import_boundary_test.go`.
3. **`agentos/control` and `agentos/process` never import each other**, and neither imports
   `agentos/platform` (the facade sits above them). Enforced by the same test.
4. **Backend adapters must not import `agentos/process`** (execution stays out of business
   semantics). Enforced by `TestBackendAdaptersDoNotImportProcessLayer`.
5. **The AgentOS runtime use case and backend adapters stay decoupled from infrastructure wiring.**
   `internal/usecase/agentosruntime` must not import `internal/repo`, `internal/adapter`, or
   `internal/temporal`; the adapters under `internal/adapter/agentos` must not import
   `internal/usecase/eventing`. The exact forbidden import prefixes live in
   `scripts/check_import_boundary.sh`, which fails CI on violation.
6. **The public swagger must not expose internal `entity.*` definitions.** Enforced by
   `docs/public_boundary_test.go`.

Run `make check-import-boundary` and `make test` after touching imports anywhere near these lines.

## Where code goes

Decide by asking what the code knows about:

| The code knows about… | It belongs in | Shape |
| --- | --- | --- |
| nothing but the domain (signals, runs, plans) | `agentos/core`, `agentos/control`, `agentos/process` | exported types + sentinel errors, zero engine imports |
| a cross-plane composition convenience | `agentos/platform` | thin facade, imports both planes |
| Temporal, Postgres, Redis wiring for those contracts | `agentos/temporal` | adapter types implementing the contracts |
| an app-level use case | `internal/usecase/<domain>/` | methods on a use-case struct, interface in `internal/usecase/contracts.go` |
| SQL, a table, a driver error code | `internal/repo/persistent/<domain>_postgres.go` + `queries/<domain>.sql` | sqlc-generated bindings only |
| an outbound agent backend (HTTP/gRPC/Temporal/DSH) | `internal/adapter/agentos/<kind>backend/` | implements the backend port |
| an HTTP status or a JSON envelope | `internal/controller/restapi/v1/` | handler + DTOs in `internal/controller/restapi/v1/request/` and `internal/controller/restapi/v1/response/` |
| a server, pool, client, or middleware with no domain knowledge | `pkg/<name>/` or `internal/pkg/<name>/` | reusable package |

`internal/entity` still carries the legacy native-loop domain types (`agent.go`, `step.go`,
`tool_call.go`, …) with their sentinels in `internal/entity/errors.go`; the AgentOS contracts carry
theirs in `agentos/core`.

## The handler contract

Every REST handler in `internal/controller/restapi/v1/` follows the same shape. Copy it from a
neighbouring handler (`agentos_runs.go` is a good example) rather than inventing a new one.

1. **Gate on the capability.** If the handler backs an optional component, a nil dependency answers
   404 with an explicit message — not a panic, not a silent pass-through.
2. **Decode into a DTO from `internal/controller/restapi/v1/request/`.** Never decode into an
   entity or an `agentos/*` type directly.
3. **Validate structurally** with the injected validator (`r.v.Struct(&req)`). Domain rules live in
   the use case or on domain types — never duplicated here.
4. **Resolve the tenant and authorize — the only sanctioned way.** `r.tenantFromRequest(ctx,
   projectID, action, objectKind)` takes the account half from the authenticated principal and the
   project half from the request, authorizes the pair, and writes the error response itself on
   failure (the handler returns `nil`). **Handlers never read an account id from a body, query, or
   path parameter — a self-reported tenant is not an identity.** By-id operations use
   `runActorFromRequest` and rely on the runtime's ownership check.
5. **Call the use case with `ctx.UserContext()`** (not `ctx.Context()`, which drops the trace).
6. **Map errors to responses.** `errorResponse(ctx, status, msg)` builds the envelope; map
   `errors.Is` against sentinels. When the response is already committed, `writeError` reports only
   a bool — do not continue handling after a written error.
7. **Annotate for swagger** (`@Summary` … `@Router`) and run `make swag-v1`.

## Conventions that bite

- **Sentinel-first errors.** Domain failures are sentinels (`agentos/core` `Err*`,
  `internal/entity/errors.go`). Wrap with context as `fmt.Errorf("%w: …", ErrX)`; the caller maps
  `errors.Is`. `err113` rejects ad-hoc `errors.New` for dynamic failures.
- **The linter is strict.** `.golangci.yml` enables ~40 linters. The ones that reject
  otherwise-fine code: `wsl_v5` and `nlreturn` (blank line before `return`, around blocks),
  `funlen`, `cyclop`/`gocyclo`/`gocognit`, `mnd` (named constants, not magic numbers; unexported
  constants prefixed `_`), `gochecknoglobals`/`gochecknoinits`, `exhaustive` (enum switches need
  every case or a `default`), `dupl`, `paralleltest` (tests call `t.Parallel()`), `godot`
  (comments end with a period).
- **Config is environment-only.** `config/config.go` parses env vars with `caarlos0/env/v11`. A new
  setting needs the struct field, an entry in `.env.example`, and — if the container needs it — the
  `environment` block in `docker-compose.dev.yml`.
- **No package-level state.** Constructors take dependencies as arguments; wiring happens once
  across the modular `internal/app/app*.go` files (`app.go`, `app_infra.go`, `app_http.go`,
  `app_temporal_control.go`, `app_backends.go`).
- **Keep files cohesive and avoid God files.** Target `<= 500` lines for new production Go files;
  decompose by domain aggregate or concern instead of expanding monolithic files. Prefer narrow
  ports/adapters, registries/factories, and functional options over procedural wiring switches.
- **Do not reinvent mature components.** Delegate model routing, pricing tables, and billing engines
  to Bifrost (or host finance systems), keeping GoAgent focused on immutable `usage_facts` and
  control-plane governance; delegate sandboxes to external runtimes/environment providers. Pure
  control-plane deployments must boot cleanly with no Redis, Centrifugo, NATS, or native LLM YAML.
- **Zero database foreign keys and zero `public.` hardcoding.** Enforce cross-table invariants in
  explicit transactions, `CHECK` constraints, triggers, and dynamic fail-closed RLS (`migrations/rls/`).
- **No runtime SQL.** Every persistent query is a sqlc binding (below). No ORM, no query builder,
  no string-concatenated SQL in production code.

## Generated files — do not hand-edit

| File | Regenerated by |
| --- | --- |
| `docs/docs.go`, `docs/swagger.json`, `docs/swagger.yaml` | `make swag-v1` |
| `docs/schemas/*.schema.json` (run-plan, plan-delta, capability, artifact catalogs) | `make agentos-plan-schema` |
| `internal/repo/persistent/sqlcgen/` | `make sqlc` |
| `internal/usecase/mocks_repo_test.go`, `mocks_usecase_test.go` | `make mock` |
| `docs/api-surface/*.txt` | `make api-surface` |

## Database and migrations

- `migrations/` uses per-module embedded golang-migrate directories (`migrations/<module>/`),
  organized into seven independent, schema-agnostic, foreign-key-free domain modules: `control`,
  `governance`, `conversation`, `metering`, `catalog`, `channel`, and `rls`. Each module tracks its own version table
  (`schema_migrations_<module>`) so host apps can install, upgrade, or roll back only the modules
  they use without interference (`migrations/embed.go`). Create new pairs with
  `MIGRATE_MODULE=<module> make migrate-create <name>`. A missing or lossy down migration is a
  review failure — CI (`make migration-drill`) rolls every module down and back up.
- The app applies migrations itself at startup only when built with the `migrate` build tag;
  deployments use `cmd/agentos-migrate` (supports `--modules` / `AGENTOS_MIGRATION_MODULES`).
- Query access is SQL-first: statements live in `internal/repo/persistent/queries/*.sql` and compile
  to pgx/v5 bindings in `internal/repo/persistent/sqlcgen/`. `make sqlc-check` (in `pre-commit`)
  fails when bindings are stale. When a migration adds a table your queries touch, add it to the
  `schema` list in `sqlc.yaml`. `sqlc.yaml` maps `uuid`→`string`, `timestamptz`→`time.Time`,
  `numeric`→`float64`.
- Binding idioms that matter: an empty-string-means-absent filter is
  `(sqlc.arg(x)::text = '' OR col = sqlc.arg(x)::text)` — never `narg` (`NULL::text = ''` is NULL
  and silently excludes every row); a partial update is `col = COALESCE(sqlc.narg(col)::type, col)`;
  repeated protocol shapes live once in `internal/repo/persistent/agentos_process_platform_helpers.go`.
- **Tenant isolation backstop.** Every table with an `account_id` column carries a fail-closed
  row-level-security policy keyed on the `app.account_id` / `app.tenant_mode` session GUCs, plus
  the restricted `goagent_app` role. A migration that adds a tenant-keyed table adds its policy in
  the same migration. The session contract and the activation plan live in
  `docs/architecture/rls-tenant-isolation.md`; the behavior is proven by
  `TestTenantRLSIsolation` under `make postgres-integration-test`.

## Workflow determinism

`agentos/temporal/*_workflow.go` and `agentos/temporal/run_supervisor.go` files must not contain `time.Now`, `rand.*`, `os.Getenv`,
`http.Get/Post/Do`, or `sql.Open`, and must not import `os`, `database/sql`, `net/http`, or the
rand packages. Tests are exempt — they hand wall-clock values in as inputs.
`make check-workflow-determinism` fails loudly, including when the file layout changes so the guard
would silently stop matching.

## Tests

- **Unit** (`make test`): `./agentos/... ./internal/... ./migrations/... ./pkg/...` with `-race`. Table-driven,
  `t.Parallel()` everywhere (`paralleltest` enforces it). Use-case tests use the generated gomock
  mocks from `make mock`.
- **Integration** (`make compose-up-integration-test`): runs inside the docker network against a
  mock LLM and mock agent backends (`integration-test/`). It cannot resolve container hostnames on
  the host.
- **Postgres integration** (`make postgres-integration-test`): `./internal/repo/persistent` with
  build tag `postgres_integration`, against `GOAGENT_POSTGRES_TEST_URL`.
- **Suites** (`make agentfw-load-suite`, `make agentfw-security-suite`): load/soak and security
  validation for the native framework.

Never claim a change is done without `make format`, `make linter-golangci`, and `make test` passing
— `make pre-commit` runs the full set.

## Versioning and public contracts

The versioning policy lives in [`docs/versioning.md`](docs/versioning.md). In short: semver tags,
[`CHANGELOG.md`](CHANGELOG.md) records every release, and the exported surface of the public
`agentos/*` packages is snapshotted under `docs/api-surface/`. A pull request that changes that
surface must regenerate the snapshot (`make api-surface`) and describe the change in the
changelog's *Unreleased* section; `make check-api-surface` fails in CI when they are out of sync.

## READMEs must be updated as a set

`README.md` (English) is canonical. `README_RU.md` and `README_CN.md` mirror it **section for
section** — same headings in the same order, same tables, same code blocks, same links. Translate
the prose; leave identifiers, paths, `make` targets, URLs, env var names, and code blocks verbatim.
Heading levels match exactly across the three files, and each translation's internal anchors are
localized. When a change touches what a README documents (endpoints, structure, env vars, make
targets), update all three in the same change.

## archive/ is frozen reference material

`archive/` contains snapshots of other projects (go-clean-template, kagent, ax, …), each with its
own `go.mod`. They are reference material for design decisions — never import from them, never
"fix" them, never lint them. Build and format targets operate on this module only; keep it that way.
