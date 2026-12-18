-- name: UpsertMCPProfile :one
INSERT INTO mcp_profiles (
    profile_id, account_id, project_id, name, description,
    gateway_kind, gateway_endpoint, virtual_key_ref,
    allowed_tools, approval_required_tools, metadata, enabled,
    updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8,
    $9, $10, $11, $12,
    NOW()
)
ON CONFLICT (profile_id) DO UPDATE SET
    name = EXCLUDED.name,
    description = EXCLUDED.description,
    gateway_kind = EXCLUDED.gateway_kind,
    gateway_endpoint = EXCLUDED.gateway_endpoint,
    virtual_key_ref = EXCLUDED.virtual_key_ref,
    allowed_tools = EXCLUDED.allowed_tools,
    approval_required_tools = EXCLUDED.approval_required_tools,
    metadata = EXCLUDED.metadata,
    enabled = EXCLUDED.enabled,
    updated_at = NOW()
WHERE mcp_profiles.account_id = EXCLUDED.account_id
  AND mcp_profiles.project_id = EXCLUDED.project_id
RETURNING *;

-- name: GetMCPProfile :one
SELECT * FROM mcp_profiles
WHERE account_id = $1 AND project_id = $2 AND profile_id = $3;

-- name: ListMCPProfiles :many
SELECT * FROM mcp_profiles
WHERE account_id = $1
  AND project_id = $2
  AND (NOT sqlc.arg(only_enabled)::boolean OR enabled = TRUE)
ORDER BY name ASC, profile_id ASC;

-- name: DeleteMCPProfile :execrows
DELETE FROM mcp_profiles
WHERE account_id = $1 AND project_id = $2 AND profile_id = $3;
