-- name: UpsertSkillPackage :one
INSERT INTO skill_packages (
    skill_id, slug, name, description, scope,
    account_id, project_id, owner_user_id, source,
    latest_version, enabled, metadata, updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12, NOW()
)
ON CONFLICT (scope, account_id, project_id, owner_user_id, slug) DO UPDATE SET
    name = EXCLUDED.name,
    description = EXCLUDED.description,
    source = EXCLUDED.source,
    latest_version = CASE
        WHEN EXCLUDED.latest_version <> '' THEN EXCLUDED.latest_version
        ELSE skill_packages.latest_version
    END,
    enabled = EXCLUDED.enabled,
    metadata = EXCLUDED.metadata,
    updated_at = NOW()
RETURNING *;

-- name: GetSkillPackageByID :one
SELECT * FROM skill_packages
WHERE skill_id = $1;

-- name: GetSkillPackageByScopeSlug :one
SELECT * FROM skill_packages
WHERE scope = $1
  AND account_id = $2
  AND project_id = $3
  AND owner_user_id = $4
  AND slug = $5;

-- name: ListVisibleSkillPackages :many
SELECT * FROM skill_packages
WHERE (NOT sqlc.arg(only_enabled)::boolean OR enabled = TRUE)
  AND (
      scope = 'global'
      OR (scope = 'account' AND account_id = sqlc.arg(account_id)::text)
      OR (scope = 'project' AND account_id = sqlc.arg(account_id)::text AND project_id = sqlc.arg(project_id)::text)
      OR (scope = 'user' AND account_id = sqlc.arg(account_id)::text AND owner_user_id = sqlc.arg(owner_user_id)::text)
  )
  AND (sqlc.arg(scope_filter)::text = '' OR scope = sqlc.arg(scope_filter)::text)
ORDER BY slug ASC, scope ASC;

-- name: InsertSkillVersion :one
INSERT INTO skill_versions (
    version_id, skill_id, scope, account_id, version,
    content_sha256, blob_uri, size_bytes, encrypted,
    instructions_summary, manifest_json, published_by
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, $11, $12
)
ON CONFLICT (skill_id, version) DO NOTHING
RETURNING *;

-- name: GetSkillVersion :one
SELECT * FROM skill_versions
WHERE skill_id = $1 AND version = $2;

-- name: GetSkillVersionByDigest :one
SELECT * FROM skill_versions
WHERE content_sha256 = $1
  AND (scope = 'global' OR account_id = $2)
ORDER BY created_at DESC
LIMIT 1;

-- name: ListSkillVersions :many
SELECT * FROM skill_versions
WHERE skill_id = $1
ORDER BY created_at DESC;

-- name: UpsertSkillBinding :one
INSERT INTO skill_bindings (
    binding_id, scope, account_id, project_id, owner_user_id,
    target_backend, skill_id, pinned_version, previous_version,
    enabled, updated_at
) VALUES (
    $1, $2, $3, $4, $5,
    $6, $7, $8, $9,
    $10, NOW()
)
ON CONFLICT (scope, account_id, project_id, owner_user_id, target_backend, skill_id) DO UPDATE SET
    previous_version = CASE
        WHEN skill_bindings.pinned_version <> EXCLUDED.pinned_version THEN skill_bindings.pinned_version
        ELSE skill_bindings.previous_version
    END,
    pinned_version = EXCLUDED.pinned_version,
    enabled = EXCLUDED.enabled,
    updated_at = NOW()
RETURNING *;

-- name: GetSkillBindingByID :one
SELECT * FROM skill_bindings
WHERE binding_id = $1;

-- name: RollbackSkillBinding :one
UPDATE skill_bindings
SET pinned_version = previous_version,
    previous_version = pinned_version,
    updated_at = NOW()
WHERE binding_id = $1
  AND (scope = 'global' OR account_id = $2)
  AND previous_version <> ''
RETURNING *;

-- name: ListActiveBindingsForTurn :many
SELECT
    b.binding_id,
    b.scope AS binding_scope,
    b.target_backend,
    b.pinned_version,
    b.previous_version,
    p.skill_id,
    p.slug,
    p.name,
    p.scope AS package_scope,
    p.latest_version,
    v.version AS resolved_version,
    v.content_sha256,
    v.blob_uri,
    v.size_bytes,
    v.encrypted,
    v.instructions_summary,
    v.manifest_json
FROM skill_bindings b
JOIN skill_packages p ON p.skill_id = b.skill_id
JOIN skill_versions v
  ON v.skill_id = p.skill_id
 AND v.version = CASE WHEN b.pinned_version <> '' THEN b.pinned_version ELSE p.latest_version END
WHERE b.enabled = TRUE
  AND p.enabled = TRUE
  AND (b.target_backend = '*' OR b.target_backend = sqlc.arg(target_backend)::text)
  AND (
      b.scope = 'global'
      OR (b.scope = 'account' AND b.account_id = sqlc.arg(account_id)::text)
      OR (b.scope = 'project' AND b.account_id = sqlc.arg(account_id)::text AND b.project_id = sqlc.arg(project_id)::text)
      OR (b.scope = 'user' AND b.account_id = sqlc.arg(account_id)::text AND b.owner_user_id = sqlc.arg(owner_user_id)::text)
  )
ORDER BY p.slug ASC;
