# Delivery evidence and remaining acceptance

This is an implementation ledger, not a replacement for the five root planning
documents. Authority: the product strategy §11 ordering and §10 evidence gates;
engineering acceptance: the improvement review PR-05 through PR-09.

A type, mock, or unit test is not evidence of a working cloud integration.
Status is deliberately tracked separately for implementation and acceptance.

| Deliverable | Implemented evidence | Remaining acceptance |
| --- | --- | --- |
| Durable dispatch | Attempt store, dispatch outbox and relay, cancel dispatch gate | Real guest receipt loss and cold restart; controller/workflow recovery |
| Backend contract | Native, dsh, HTTP, gRPC, Temporal-external shared conformance | Full end-to-end backend fault matrix; negatives must be authoritative for the operation being retried |
| Environment model | EnvironmentManifest, lease/readiness types, environment-contract ADR | Provider ownership, durable reconciliation, actual readiness enforcement; current types alone do not provision or admit environments |
| Joint upstream revision | Archived env `281e86085bb0b6d3090ff3fa82d722cf0d9f2f0b`, Substrate `0ddbf78d54bb6da2ccb01125b7e085aa14d555a6` | Joint compile/protocol/image/runtime compatibility, immutable image digests, real cluster evidence |
| Guest execution | Upstream public process/filesystem service identified | Stable start operation identity, dedup/query, durable exit evidence, cancellation and cold-restart unknown semantics |
| Tool execution policy | One resolved policy, no in-pipeline side-effect retry; native callers conservatively mark possible side effects | Durable owner claim, concurrent duplicate prevention, ambiguous-outcome recovery |
| Governance approval | Immutable tool-call content binding; memory and PostgreSQL full-status CAS; database-time deadline checked after row lock; real PostgreSQL concurrency and expiry tests | Immutable implementation/config/target version binding, atomic execution ownership and remote recovery |
| Billing | Existing transactional settlement plus new opt-in immutable raw usage facts, explicit priced/unpriced, exact nanoUSD; real PostgreSQL concurrent replay and tenant tests | Gateway wiring, pre-execution reservations, valuation/settlement reconciliation, run/plan projections, retained unknown costs and trusted upper bounds |
| Cloud reference | Selected direct Substrate + public env guest route | Authenticated API calls, preparation checks, artifacts, interruption/recovery and deployment evidence |
| Release | Changelog and API snapshot mechanisms exist | Evidence-backed capability table, three synchronized READMEs, tutorial/demo, compatibility/upgrade limitations |

## Verified local prerequisites (2026-11-06)

- Reference repository HEADs match the two revisions above.
- Host toolchain: Go 1.26.5. The archived env module requires Go 1.27.0;
  importing it into the root module without an explicit toolchain decision is
  not a verified compatible integration.
- Docker is available. Existing PostgreSQL and Temporal containers belong to
  another stack; they must not be stopped or reconfigured by this work.
- `kubectl`, `kind`, and `protoc` were not found on PATH during initial survey.
  No real Substrate cluster acceptance has been performed.

## Local acceptance completed for state/evidence slice

- `make format`, `make linter-golangci` (zero issues), `make test` (race),
  `make check-import-boundary`, `make check-workflow-determinism`: passed.
- `make postgres-integration-test`: passed against an isolated-per-test schema
  on the available PostgreSQL instance; no existing application data was changed.
- `make migration-drill`: passed on a dedicated disposable PostgreSQL cluster.
  The first attempt on a separate database in the shared cluster could not drop
  the cluster-wide `goagent_app` role because another database depended on it;
  this was an isolation problem, not evidence that migration reversal passed.
  No other database or role dependencies were removed to bypass the failure.
- Patched pinned upstream `make env-guest-test` passed for the initial core
  operation patch with `-race -count=3 -shuffle=on`; subsequent protocol and
  safety changes require rerunning this acceptance before calling them verified.
- Go 1.27.3 was downloaded and executed in the integration-local cache.
  Pinned Buf 1.47.2 and Go/gRPC generators are installed locally; a missing
  system `protoc` is therefore not a blocker. No cluster acceptance is implied.

## Rules for closing items

Record exact Makefile commands, real exit codes, revision/image identities and
fault observations with each slice. Never call an RPC success proof of process
exit, a provider health endpoint proof of application readiness, or a local
ledger proof of remote exactly-once execution. Pending or unknown execution
must not be silently retried, expired, or converted into success.
