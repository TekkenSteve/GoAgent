-- name: UpsertChannelInstance :one
INSERT INTO channel_instances (
    instance_id, account_id, project_id, platform, bot_name,
    gateway_kind, gateway_endpoint, external_bot_id,
    rate_limit_rpm, enabled, metadata, updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8,
    $9, $10, $11, NOW()
)
ON CONFLICT (instance_id) DO UPDATE SET
    platform = EXCLUDED.platform,
    bot_name = EXCLUDED.bot_name,
    gateway_kind = EXCLUDED.gateway_kind,
    gateway_endpoint = EXCLUDED.gateway_endpoint,
    external_bot_id = EXCLUDED.external_bot_id,
    rate_limit_rpm = EXCLUDED.rate_limit_rpm,
    enabled = EXCLUDED.enabled,
    metadata = EXCLUDED.metadata,
    updated_at = NOW()
WHERE channel_instances.account_id = EXCLUDED.account_id
  AND channel_instances.project_id = EXCLUDED.project_id
RETURNING *;

-- name: GetChannelInstance :one
SELECT * FROM channel_instances
WHERE account_id = $1 AND instance_id = $2;

-- name: ListChannelInstances :many
SELECT * FROM channel_instances
WHERE account_id = $1
  AND project_id = $2
ORDER BY platform ASC, bot_name ASC;

-- name: UpsertChannelBinding :one
INSERT INTO channel_bindings (
    binding_id, account_id, project_id, instance_id,
    chat_scope, external_chat_id, trigger_mode, trigger_prefix,
    allowed_user_ids, target_backend_kind, target_backend_name,
    agent_id, model_ref, mcp_profile_id, system_prompt,
    enabled, metadata, updated_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8,
    $9, $10, $11,
    $12, $13, $14, $15,
    $16, $17, NOW()
)
ON CONFLICT (binding_id) DO UPDATE SET
    instance_id = EXCLUDED.instance_id,
    chat_scope = EXCLUDED.chat_scope,
    external_chat_id = EXCLUDED.external_chat_id,
    trigger_mode = EXCLUDED.trigger_mode,
    trigger_prefix = EXCLUDED.trigger_prefix,
    allowed_user_ids = EXCLUDED.allowed_user_ids,
    target_backend_kind = EXCLUDED.target_backend_kind,
    target_backend_name = EXCLUDED.target_backend_name,
    agent_id = EXCLUDED.agent_id,
    model_ref = EXCLUDED.model_ref,
    mcp_profile_id = EXCLUDED.mcp_profile_id,
    system_prompt = EXCLUDED.system_prompt,
    enabled = EXCLUDED.enabled,
    metadata = EXCLUDED.metadata,
    updated_at = NOW()
WHERE channel_bindings.account_id = EXCLUDED.account_id
  AND channel_bindings.project_id = EXCLUDED.project_id
RETURNING *;

-- name: GetChannelBinding :one
SELECT * FROM channel_bindings
WHERE account_id = $1 AND binding_id = $2;

-- name: ListChannelBindings :many
SELECT * FROM channel_bindings
WHERE account_id = $1
  AND project_id = $2
  AND (sqlc.arg(instance_id)::text = '' OR instance_id = sqlc.arg(instance_id)::text)
ORDER BY instance_id ASC, chat_scope ASC, external_chat_id ASC;

-- name: MatchChannelBindings :many
SELECT * FROM channel_bindings
WHERE account_id = $1
  AND instance_id = $2
  AND enabled = TRUE
  AND (chat_scope = sqlc.arg(chat_scope)::text OR chat_scope = 'any')
  AND (external_chat_id = sqlc.arg(external_chat_id)::text OR external_chat_id = '*');

-- name: DeleteChannelBinding :execrows
DELETE FROM channel_bindings
WHERE account_id = $1 AND project_id = $2 AND binding_id = $3;

-- name: UpsertChannelThreadLink :one
INSERT INTO channel_thread_links (
    link_id, account_id, project_id, instance_id,
    external_chat_id, external_thread_id, thread_id, active_run_id, updated_at
) VALUES (
    $1, $2, $3, $4,
    $5, $6, $7, $8, NOW()
)
ON CONFLICT (account_id, instance_id, external_chat_id, external_thread_id) DO UPDATE SET
    active_run_id = CASE
        WHEN EXCLUDED.active_run_id <> '' THEN EXCLUDED.active_run_id
        ELSE channel_thread_links.active_run_id
    END,
    updated_at = NOW()
RETURNING *;

-- name: GetChannelThreadLink :one
SELECT * FROM channel_thread_links
WHERE account_id = $1
  AND instance_id = $2
  AND external_chat_id = $3
  AND external_thread_id = $4;

-- name: InsertChannelAuditEvent :one
INSERT INTO channel_audit_events (
    event_id, account_id, project_id, instance_id, binding_id,
    platform, chat_scope, external_chat_id, external_user_id,
    event_kind, decision, reason, run_id, action_id, metadata
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12, $13, $14, $15
)
RETURNING *;

-- name: ListChannelAuditEvents :many
SELECT * FROM channel_audit_events
WHERE account_id = $1
  AND project_id = $2
  AND (sqlc.arg(decision)::text = '' OR decision = sqlc.arg(decision)::text)
  AND (sqlc.arg(binding_id)::text = '' OR binding_id = sqlc.arg(binding_id)::text)
ORDER BY created_at DESC
LIMIT $3;

-- name: CountChannelAuditEventsByDecision :many
SELECT decision, count(*)::bigint AS total
FROM channel_audit_events
WHERE account_id = $1
  AND project_id = $2
GROUP BY decision
ORDER BY decision ASC;
