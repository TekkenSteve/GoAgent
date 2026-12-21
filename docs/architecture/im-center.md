# IM Center: Pure-Channel IM Gateway + GoAgent Governance, Monitoring & Audit

GoAgent separates **IM protocol transport** from **agent orchestration, group/DM routing, authorization, and auditing**:

- **Pure IM Transport Layer (Zero AI Plugins — Never Competes with GoAgent)**:
  - **Recommended Visual Option — `Koishi` + `Satori` (`koishijs/koishi:v1.16.0`)**: Mature cross-platform IM gateway with a point-and-click Web Console (`http://127.0.0.1:5140`, started via `make compose-up-im`) and 15+ official adapters (Feishu `lark`, DingTalk `dingtalk`, WeCom `wecom`, QQ, Slack, Discord, Telegram, WhatsApp, LINE). [`deploy/koishi/koishi.yml`](../../deploy/koishi/koishi.yml) ships strictly with **zero AI/LLM plugins**.
  - **Headless Python Alternative — `TencentCloud/octop-gateway`**: Teams maintaining their own admin UI can bridge Feishu/DingTalk/WeCom/QQ/Telegram/Discord/MQTT via `octop-gateway` and forward normalized events to the exact same `POST /v1/agentos/channels/inbound` endpoint.
- **Control Plane Governance (`migrations/channel/`)**: GoAgent owns every group/DM binding, trigger rule (`mention`/`prefix`/`all`), OpenFGA permission check (`channel:invoke`, `channel:approve`), RPM rate limit, thread/run mapping (with automatic MCP + Skill Hub enrichment), and an **append-only immutable audit log** (`channel_audit_events` with SQL immutability trigger + RLS).

---

## 1. Quickstart with Koishi + Satori

1. Start the zero-AI Koishi gateway:
   ```sh
   make compose-up-im
   ```
2. Open the visual Web Console at `http://127.0.0.1:5140`, open **Plugin Market**, install the IM adapter(s) you need (e.g., `adapter-lark` for Feishu, `adapter-dingtalk`, `adapter-wecom`, `adapter-slack`), fill in AppID/AppSecret, and toggle enabled.
3. Register that bot instance and bind specific groups or DMs in GoAgent:

```http
POST /v1/agentos/channels/instances
Authorization: Bearer <tenant-jwt>
Content-Type: application/json

{
  "instance_id": "feishu-soc-bot",
  "project_id": "soc-prod",
  "platform": "feishu",
  "bot_name": "SOC Response Bot",
  "gateway_kind": "koishi_satori",
  "gateway_endpoint": "http://koishi:5140/satori",
  "rate_limit_rpm": 60
}
```

Bind a specific Feishu group (`oc_secops_warroom`) to `python-soc` with `@mention` trigger and an MCP profile, while binding a separate DM rule to another backend:

```http
PUT /v1/agentos/channels/bindings
Authorization: Bearer <tenant-jwt>
Content-Type: application/json

{
  "binding_id": "feishu-secops-group",
  "project_id": "soc-prod",
  "instance_id": "feishu-soc-bot",
  "chat_scope": "group",
  "external_chat_id": "oc_secops_warroom",
  "trigger_mode": "mention",
  "allowed_user_ids": ["ou_alice", "ou_bob"],
  "target_backend_kind": "http",
  "target_backend_name": "python-soc",
  "mcp_profile_id": "bifrost-soc-prod"
}
```

---

## 2. Fail-Closed Inbound Governance, Monitoring & Audit

Every inbound event sent to `POST /v1/agentos/channels/inbound` passes five strict gates:
1. **Instance check**: Unknown or disabled instance → `denied_instance` (audited).
2. **Finest-grained binding match**: Exact `(chat_scope, external_chat_id)` beats wildcards (`*`, `any`). Unbound groups or stranger DMs **fail closed** → `denied_unbound` (audited, HTTP `403`).
3. **Trigger filter**: `mention`, `prefix` (e.g. `/soc`), or `all`. Non-matching group chatter is cleanly ignored without starting a run → `ignored_trigger` (audited, HTTP `200`).
4. **Dual-layer authorization**: `allowed_user_ids` + **[OpenFGA](openfga-authz.md)** `channel:invoke` on `im_binding:<binding_id>` → denials record `denied_authz` (HTTP `403`).
5. **Per-instance RPM rate limit**: Exceeding `rate_limit_rpm` records `denied_rate_limit` (HTTP `429`).
6. **Thread & Run Dispatch**: Links `(instance_id, external_chat_id, external_thread_id)` idempotently to an AgentOS `thread_id`, injects `agentos.channel.*`, `agentos.mcp.*`, and `agentos.skills.*` metadata, and starts or signals the target backend.

Query real-time permission monitoring counters and the immutable audit trail anytime:

```http
GET /v1/agentos/channels/audits?project_id=soc-prod&limit=100
```

Returns `counts_by_decision` (`dispatched`, `denied_authz`, `denied_unbound`, `denied_rate_limit`, `approval_approved`, `approval_rejected`, `ignored_trigger`) alongside recent append-only `channel_audit_events`.

---

## 3. Interactive IM Approval Cards (`GovernedAction` Loop)

When any backend triggers a high-risk `GovernedAction` (e.g., via MCP Hub `edr.isolate_host`), the IM gateway renders an interactive approval card in the group or DM. Clicking **Approve** or **Reject** calls:

```http
POST /v1/agentos/channels/approvals/callback
Authorization: Bearer <gateway-jwt>
Content-Type: application/json

{
  "event_id": "feishu-card-cb-901",
  "binding_id": "feishu-secops-group",
  "action_id": "act-isolate-99",
  "external_user_id": "ou_secops_lead",
  "approved": true,
  "reason": "Verified lateral movement indicators"
}
```

GoAgent enforces OpenFGA `channel:approve` on `im_binding:<binding_id>`, resolves the `GovernedAction` idempotently, and appends an immutable `approval_approved` / `approval_rejected` record to `channel_audit_events`.
