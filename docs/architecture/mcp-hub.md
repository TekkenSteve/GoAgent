# Central MCP Hub (Bifrost MCP Gateway + GoAgent Governance)

GoAgent does **not** re-implement an MCP client or proxy inside its control-plane process. Instead, it separates **MCP data-plane proxying** from **tenant authorization, dispatch binding, and high-risk tool approval**:

- **Data Plane (Phase 1 default, zero extra infrastructure)**: **[Bifrost AI Gateway](bifrost-llm-hub.md)** (`maximhq/bifrost:v2.9.0`, already orchestrated via `make compose-up-gateway`) includes a native **MCP Gateway** where upstream MCP servers (SIEM, EDR, Jira, GitHub, internal DBs) are registered **once** and exposed behind per-project **Virtual Keys**.
- **Enterprise Scale-Out Option**: Swap or run **[IBM ContextForge (`mcp-gateway`)](https://github.com/IBM/mcp-context-forge)** alongside Bifrost by setting `"gateway_kind": "contextforge"` on the profile — no GoAgent code changes required.
- **Control Plane (`migrations/catalog/`)**: GoAgent stores tenant-isolated `mcp_profiles` (RLS-protected), synchronizes ownership tuples to **[OpenFGA](openfga-authz.md)**, injects standardized `agentos.mcp.*` metadata when dispatching runs, and gates destructive tools behind GoAgent `GovernedAction` approvals.

---

## 1. Register an MCP Profile in GoAgent

After registering your upstream MCP servers and issuing a scoped Virtual Key in Bifrost (`http://127.0.0.1:8088`), bind that gateway profile to a tenant project:

```http
POST /v1/agentos/mcp/profiles
Authorization: Bearer <tenant-jwt>
Content-Type: application/json

{
  "profile_id": "bifrost-soc-prod",
  "project_id": "soc-prod",
  "name": "SOC Production MCP",
  "gateway_kind": "bifrost",
  "gateway_endpoint": "http://bifrost:8080/mcp",
  "virtual_key_ref": "vk_soc_prod",
  "allowed_tools": ["siem.*", "edr.get_host", "edr.isolate_host"],
  "approval_required_tools": ["edr.isolate_*"]
}
```

- **Fail-closed allowlist**: An empty `allowed_tools` array denies every tool; pass explicit patterns (`"siem.*"`) or `"*"` to allow all tools visible to the Bifrost Virtual Key.
- **Zero raw secrets in GoAgent**: `virtual_key_ref` stores a Bifrost Virtual Key ID or secret-manager reference — never upstream provider credentials.
- **Automatic OpenFGA sync**: When `AUTHZ_ENGINE=openfga` is active, GoAgent automatically writes `account` and `project` ownership tuples for `mcp_profile:<profile_id>` so project operators inherit `usable_by` and project/account admins inherit `admin`.

---

## 2. Dispatch Runs with `mcp_profile_id`

Any external runtime (Python LangGraph, AI SOC, DSH, Claude Code, Artex) receives its authorized MCP gateway configuration automatically when `mcp_profile_id` is passed on `POST /v1/agentos/runs`:

```json
{
  "run_id": "soc-alert-2048",
  "project_id": "soc-prod",
  "mcp_profile_id": "bifrost-soc-prod",
  "backend": { "kind": "http", "name": "python-soc" },
  "user_message": "Investigate lateral movement on host web-03"
}
```

GoAgent validates tenant scope + OpenFGA `mcp:use` authorization and injects five standardized keys into `RunSpec.Metadata`:

| Metadata Key | Example Value |
| --- | --- |
| `agentos.mcp.profile_id` | `bifrost-soc-prod` |
| `agentos.mcp.gateway_kind` | `bifrost` |
| `agentos.mcp.gateway_endpoint` | `http://bifrost:8080/mcp` |
| `agentos.mcp.virtual_key_ref` | `vk_soc_prod` |
| `agentos.mcp.policy_json` | `{"allowed_tools":["siem.*","edr.get_host","edr.isolate_host"],"approval_required_tools":["edr.isolate_*"]}` |

---

## 3. High-Risk Tool Approval Gate (`GovernedAction`)

Before executing a sensitive MCP tool, an external agent or MCP gateway hook calls GoAgent's policy evaluator:

```http
POST /v1/agentos/mcp/profiles/bifrost-soc-prod/evaluate
Authorization: Bearer <tenant-jwt>
Content-Type: application/json

{
  "project_id": "soc-prod",
  "tool_name": "edr.isolate_host",
  "run_id": "soc-alert-2048",
  "request_approval": true
}
```

- **Not in `allowed_tools`**: returns `200 OK` with `"allowed": false`.
- **Allowed & low-risk**: returns `200 OK` with `"allowed": true, "requires_approval": false`.
- **Allowed & matched in `approval_required_tools`**:
  - With `"request_approval": false`: returns `200 OK` with `"requires_approval": true`.
  - With `"request_approval": true`: automatically files a high-risk GoAgent `GovernedAction` (`approval_required: true`) and returns `202 Accepted` containing `governed_action.action_id` in `waiting_approval` state. Once an approver resolves `POST /v1/agentos/actions/{action_id}/approval` (via REST API or P3-4 IM approval cards), the action is audited and execution proceeds.
