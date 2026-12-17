# OpenFGA Authorization Center

GoAgent keeps authorization behind a single relationship-shaped port: `agentos/core.Authorizer` (`(Principal, Action, ObjectRef)`). Every REST handler and runtime gate calls that port without knowing which policy engine backs it.

- **Default (`AUTHZ_ENGINE=tenant`)**: Built-in `TenantAuthorizer` enforcing the account boundary with zero external dependencies.
- **OpenFGA (`AUTHZ_ENGINE=openfga`)**: Relationship-Based Access Control (ReBAC) backed by CNCF **[OpenFGA](https://openfga.dev/)**, sharing the deployment's PostgreSQL cluster (in its own schema/database) and supporting global, account, project, user, Skill Hub, MCP profile, and IM channel permissions from a single model.

---

## 1. Canonical Model (`deploy/openfga/model.fga`)

The versioned model defines:

- **Identities**: `user` (human or service actor from verified JWT/OIDC claims) and `agent_backend` (external backend identity).
- **Hierarchy**: `system` (global) → `account` (tenant) → `project` (scoped by tenant-safe ID `<account_id>/<project_id>` so two accounts can both use project `"default"` without colliding).
- **Project permissions**:
  - `viewer`: read-only access (`run:read`, `plan:read`, `process:read`, `workset:read`, `ledger:read`, `action:read`).
  - `operator`: execution and mutation (`run:start`, `run:signal`, `run:control`, `plan:control`, `process:write`, `workset:write`, `ledger:write`, `action:write`, `tool:execute`).
  - `approver`: high-risk `GovernedAction` approval (`action:approve`), inherited from `project#admin` or `account#approver`.
  - `admin`: full project control, inherited from `account#admin`.
- **P3 Hub objects**:
  - `skill_package`: `global` (`system`), `account`, `project`, and `user` (`owner`) visibility (`viewer`, `editor`, `assignable`).
  - `mcp_profile`: `admin` and `usable_by` (for users and `agent_backend`).
  - `im_binding`: `admin`, `approver`, and `invoker` for group/DM channel governance.

---

## 2. Fail-Closed Guarantees

1. **Account boundary invariant**: For tenant-owned control-plane kinds (`run`, `plan`, `process`, `resource`, `ledger`, `usage_fact`, `action`, `governed_action`, `workset`), `OpenFGAAuthorizer` enforces `Object.Tenant.OwnedBy(Principal.AccountID)` **before** calling OpenFGA. Cross-account requests are rejected immediately with `ErrForbidden` (`HTTP 403`).
2. **Unknown action or kind**: Unmapped actions or object kinds are denied with `ErrForbidden` — never silently allowed.
3. **Engine unavailability**: Network errors, timeouts, non-200 responses, or malformed responses from OpenFGA return `ErrAuthorizationEngineUnavailable` (mapped to `HTTP 503` by `internal/controller/restapi/v1/tenant.go`) — strictly **fail-closed**.

---

## 3. Local Development Quickstart

Start OpenFGA alongside the dev stack using the optional `authz` profile:

```bash
make compose-up-authz
./scripts/openfga/bootstrap.sh
```

The bootstrap script creates (or reuses) the `goagent` OpenFGA store, uploads [`deploy/openfga/model.json`](../../deploy/openfga/model.json), and prints the `AUTHZ_ENGINE=openfga`, `AUTHZ_OPENFGA_API_URL`, `AUTHZ_OPENFGA_STORE_ID`, and `AUTHZ_OPENFGA_MODEL_ID` environment variables to add to `.env`.

### Example Seed Tuples

Grant `alice` operator + approver access on `account-1/project-1`:

```bash
curl -fsS -X POST "http://127.0.0.1:8085/stores/${AUTHZ_OPENFGA_STORE_ID}/write" \
  -H 'Content-Type: application/json' \
  -d '{
    "writes": {
      "tuple_keys": [
        {"user": "account:account-1", "relation": "account", "object": "project:account-1/project-1"},
        {"user": "user:alice", "relation": "operator", "object": "project:account-1/project-1"},
        {"user": "user:alice", "relation": "approver", "object": "project:account-1/project-1"}
      ]
    }
  }'
```

---

## 4. Production Posture (`docker-compose.prod.yml`)

- Enable with `docker compose -f docker-compose.prod.yml --profile authz up -d` (or point `AUTHZ_OPENFGA_API_URL` at a cluster-shared OpenFGA deployment).
- Keep OpenFGA **internal-only** on `app_network` (no published port, playground disabled).
- Enable preshared-key or OIDC auth between GoAgent and OpenFGA (`AUTHZ_OPENFGA_API_TOKEN` ↔ `OPENFGA_AUTHN_PRESHARED_KEYS`).
- Back OpenFGA with managed PostgreSQL (`OPENFGA_DATASTORE_ENGINE=postgres`, dedicated database or schema separate from GoAgent tables).
- Pin `AUTHZ_OPENFGA_MODEL_ID` in production so checks always evaluate an audited, immutable model version.
