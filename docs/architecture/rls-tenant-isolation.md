# Tenant isolation backstop — RLS design and activation plan

> Status: **COMPLETE — every installed table across all 7 database modules is protected under `goagent_app` RLS, and runtime propagation is wired across HTTP auth, `internal/pkg/postgres`, `agentos/conversation`, background loops, and Temporal workflows/activities.**
>
> Proven by live PostgreSQL 18 tests: `TestTenantRLSIsolation`, `TestTenantRLSPoolHooks`,
> `TestRuntimePostgresEnforcesTenantRLSUnderAppRole`, `TestTenantRLSPropagatorCarriesScopeToWorkflowActivities`,
> and `make migration-drill`.
> Reference: [`agentos-hardening-plan.md`](agentos-hardening-plan.md) D3 (行级隔离是硬要求).

## Why RLS when every query already scopes by tenant

The application layer already threads `TenantScope{AccountID, ProjectID}` from the verified
principal through every use case into every query. RLS exists for the failure mode that
scoping cannot survive: **one query with a forgotten `WHERE account_id = …`**. Application
scoping is the front door; the policies are the wall behind it. A backdoor test that fails
closed is the only proof either layer works.

## The session contract & industry-standard table classification

Two custom GUCs drive every policy. Both are set via `set_config(name, value, is_local)` on
connection acquire (`PrepareConn`) and scrubbed to `''` on release (`AfterRelease`):

| GUC | Value | Meaning |
| --- | --- | --- |
| `app.account_id` | tenant id | The connection acts for exactly this tenant. |
| `app.tenant_mode` | `system` | The connection is a platform loop that legitimately spans tenants (outbox drainer, sweeper, plan-command recovery, metrics exporter, run-timeline projector, approval-expiry sweep). |

Following mature PostgreSQL multi-tenant practices (Citus, Nile, Supabase, GitLab Cells),
GoAgent **never** uses parent-table `EXISTS` subqueries inside RLS policies (which degrade
into nested loops on hot tables). Instead, `account_id` is denormalized onto every tenant
child and outbox table (`migrations/control/20261227000001_tenant_child_account_id.up.sql`,
`migrations/conversation/20261227000001_tenant_child_account_id.up.sql`), every policy wraps
`current_setting(...)` in a scalar subselect `(SELECT current_setting(...))` so PostgreSQL
caches it once per statement as an InitPlan (`migrations/rls/20261227000001_initplan_and_child_rls.up.sql`),
and tables are classified cleanly into four policy classes:

1. **Strict tenant tables (37 tables, incl. all 7 denormalized child/outbox tables)**:
   ```sql
   USING      (account_id::text = (SELECT current_setting('app.account_id', true))
               OR (SELECT current_setting('app.tenant_mode', true)) = 'system')
   WITH CHECK (account_id::text = (SELECT current_setting('app.account_id', true))
               OR (SELECT current_setting('app.tenant_mode', true)) = 'system')
   ```
2. **Global-read / tenant-write Skill Hub tables** (`skill_packages`, `skill_versions`, `skill_bindings`):
   `scope = 'global'` rows are readable by authenticated tenant sessions; writes stay strictly
   scoped to `app.account_id` or `system`.
3. **Cluster-wide Shared Catalog tables** (`agentos_capabilities`, `agentos_artifact_schemas`):
   Readable by any authenticated tenant or system session (`SELECT`); writable strictly by
   `app.tenant_mode = 'system'`.
4. **Deprecated legacy tables** (`agent_versions`, `agentos_tool_idempotency`):
   Locked to `app.tenant_mode = 'system'` only (fail closed for all tenant sessions).

Properties:

- **Fail closed.** Both GUCs unset → no rows visible, no writes accepted (`42501`).
- **Zero parent-table joins in RLS.** Every hot table (`agentos_messages`, `agentos_conversation_events`,
  `agentos_run_events`, `plan_nodes`) carries its own `account_id` column and leading `(account_id, ...)` index.
- **`FORCE` RLS.** Keeps non-superuser table owners honest.
- **PgBouncer note.** Direct Postgres connections and PgBouncer Session Mode work out of the box via
  `PrepareConn`/`AfterRelease`. Deployments placing PgBouncer in Transaction Pooling Mode should
  additionally bind `SET LOCAL` inside transaction boundaries.

## Roles

| Role | Who | Properties |
| --- | --- | --- |
| DSN owner (today's only role) | migrations, `cmd/agentos-migrate`, the app | owns the schema; in dev/CI it is the bootstrap superuser |
| `goagent_app` (created by the `rls` module) | the application's pools, once wired | `LOGIN`, owns nothing, no `BYPASSRLS`, DML granted on `current_schema()` |

Credentials are provisioned by the deployment (`ALTER ROLE`, compose init, or the secret
store) — never in this repository. The migration grants `goagent_app` DML on everything in
`current_schema()`; Temporal lives in its own databases, so the grant cannot reach it.

## What is proven today

`internal/repo/persistent/rls_tenant_isolation_integration_test.go`
(`make postgres-integration-test`) connects as `goagent_app` and asserts:

1. a session with no tenant state sees zero rows and its writes are rejected;
2. a tenant session sees and mutates only its own rows — cross-tenant `UPDATE`/`DELETE`
   affect 0 rows, cross-tenant `INSERT` is rejected with SQLSTATE `42501`;
3. a `system`-marked session sees every tenant;
4. resetting the GUC re-closes the session.

The down migration restores the pre-RLS state exactly (CI's `make migration-drill` rolls
the whole chain down and back up).

## Activation plan (the wiring, in dependency order)

The survey behind this plan established: no tenant in `context.Context` today (the
principal lives in Fiber Locals and dies at the handler boundary), ~60 pool-direct query
sites across 15 repositories, three transaction helpers plus hand-rolled `Begin`s, ≥3
pools per app process plus the embeddable conversation pool, and six background loops
that intentionally span tenants.

1. **Tenant into `context.Context`.** One typed, unexported key in `agentos/core`;
   `tenantFromRequest` returns a context that carries the authorized scope; use cases
   forward it. Handlers stop passing scope-only structs for this purpose.
2. **Pool plumbing.** `internal/pkg/postgres` and `agentos/conversation` gain
   `BeforeAcquire`/`AfterRelease` hooks: read the tenant from the ctx (or the system
   marker for loop contexts), `set_config` on acquire, reset both GUCs on release. The
   conversation runtime gets the same hooks on its own pool.
3. **Transaction paths.** The three tx helpers set `app.account_id` with
   `set_config(..., true)` (transaction-local) from the ctx, after `Begin`.
4. **Background loops.** The drainer, sweeper, plan-command recovery, metrics exporter,
   run-timeline projector, and approval-expiry sweep carry a system context (marker set
   on acquire); their batch claims and cross-tenant deletes then pass the policy's
   system arm.
5. **Join-only tables.** Eleven tables carry no `account_id` (conversation
   events/messages, run events, both outboxes, deferred projections, tool idempotency,
   `plan_nodes`, catalogs, `agent_versions`). Policies for them are `EXISTS`-subqueries
   through their parent (`threads`, `plans`, `agents`) or a system-only arm for the
   platform queues — landed together with the wiring that touches them, not before.
6. **Cutover.** Deployments switch the app DSN to `goagent_app`. Until then the policies
   are armed but bypassed, and this document says so.

Steps 1–4 are mechanical but wide; each lands as its own reviewed change with the
integration test extended to drive the real pool hooks.

## Non-goals

- RLS does not replace application scoping or authorization (`internal/authz`); it makes
  their failure non-catastrophic.
- No `BYPASSRLS` anywhere. The system arm is a reviewed session marker, not a role
  privilege.
- Empty-string `account_id` stays what it is today: a binding sentinel that the CHECK
  constraints keep out of storage.
