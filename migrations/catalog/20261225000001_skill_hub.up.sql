-- Skill Hub tables inside the optional catalog module (module: catalog).
--
-- Supports 4-tier layered skill resolution (global -> account -> project -> user),
-- immutable content-addressed versions, per-backend bindings with atomic rollback,
-- zero foreign keys, and zero public. schema qualifiers.

CREATE TABLE IF NOT EXISTS skill_packages (
    skill_id TEXT PRIMARY KEY,
    slug TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    scope TEXT NOT NULL
        CHECK (scope IN ('global', 'account', 'project', 'user')),
    account_id TEXT NOT NULL DEFAULT '',
    project_id TEXT NOT NULL DEFAULT '',
    owner_user_id TEXT NOT NULL DEFAULT '',
    source TEXT NOT NULL DEFAULT 'control_plane'
        CHECK (source IN ('control_plane', 'ops_hub', 'iflytek_skillhub', 'git_import', 'user_upload')),
    latest_version TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_skill_packages_scope_owner CHECK (
        (scope = 'global' AND account_id = '' AND project_id = '' AND owner_user_id = '') OR
        (scope = 'account' AND account_id <> '' AND project_id = '' AND owner_user_id = '') OR
        (scope = 'project' AND account_id <> '' AND project_id <> '' AND owner_user_id = '') OR
        (scope = 'user' AND account_id <> '' AND owner_user_id <> '')
    ),
    CONSTRAINT uq_skill_packages_scope_slug UNIQUE (scope, account_id, project_id, owner_user_id, slug)
);

CREATE INDEX IF NOT EXISTS idx_skill_packages_tenant_scope
    ON skill_packages (account_id, scope, project_id, owner_user_id, slug);

CREATE TABLE IF NOT EXISTS skill_versions (
    version_id TEXT PRIMARY KEY,
    skill_id TEXT NOT NULL,
    scope TEXT NOT NULL
        CHECK (scope IN ('global', 'account', 'project', 'user')),
    account_id TEXT NOT NULL DEFAULT '',
    version TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    blob_uri TEXT NOT NULL,
    size_bytes BIGINT NOT NULL DEFAULT 0 CHECK (size_bytes >= 0),
    encrypted BOOLEAN NOT NULL DEFAULT FALSE,
    instructions_summary TEXT NOT NULL DEFAULT '',
    manifest_json JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(manifest_json) = 'object'),
    published_by TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_skill_versions_skill_version UNIQUE (skill_id, version)
);

CREATE INDEX IF NOT EXISTS idx_skill_versions_skill_created
    ON skill_versions (skill_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_skill_versions_sha256
    ON skill_versions (content_sha256);

CREATE TABLE IF NOT EXISTS skill_bindings (
    binding_id TEXT PRIMARY KEY,
    scope TEXT NOT NULL
        CHECK (scope IN ('global', 'account', 'project', 'user')),
    account_id TEXT NOT NULL DEFAULT '',
    project_id TEXT NOT NULL DEFAULT '',
    owner_user_id TEXT NOT NULL DEFAULT '',
    target_backend TEXT NOT NULL DEFAULT '*',
    skill_id TEXT NOT NULL,
    pinned_version TEXT NOT NULL DEFAULT '',
    previous_version TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_skill_bindings_scope_owner CHECK (
        (scope = 'global' AND account_id = '' AND project_id = '' AND owner_user_id = '') OR
        (scope = 'account' AND account_id <> '' AND project_id = '' AND owner_user_id = '') OR
        (scope = 'project' AND account_id <> '' AND project_id <> '' AND owner_user_id = '') OR
        (scope = 'user' AND account_id <> '' AND owner_user_id <> '')
    ),
    CONSTRAINT uq_skill_bindings_target_skill UNIQUE (scope, account_id, project_id, owner_user_id, target_backend, skill_id)
);

CREATE INDEX IF NOT EXISTS idx_skill_bindings_resolve
    ON skill_bindings (enabled, target_backend, scope, account_id, project_id, owner_user_id);

-- Apply fail-closed tenant RLS (global read allowed; writes strictly tenant-scoped)
-- immediately if the rls module's role already exists.
DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    skill_tables text[] := ARRAY[
        'skill_packages',
        'skill_versions',
        'skill_bindings'
    ];
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'goagent_app') THEN
        FOREACH tbl IN ARRAY skill_tables LOOP
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %I.%I TO goagent_app', target_schema, tbl);
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY tenant_isolation ON %I.%I '
                'USING (scope = ''global'' OR account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'') '
                'WITH CHECK (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END LOOP;
    END IF;
END
$$;
