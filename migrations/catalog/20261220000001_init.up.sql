-- Optional catalog module (module: catalog).
--
-- Owns MCP profile bindings (P3-2) and will host Skill Hub packages/bindings (P3-3).
-- Zero foreign keys, zero public. schema qualifiers.

CREATE TABLE IF NOT EXISTS mcp_profiles (
    profile_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    name TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    gateway_kind TEXT NOT NULL DEFAULT 'bifrost'
        CHECK (gateway_kind IN ('bifrost', 'contextforge', 'custom')),
    gateway_endpoint TEXT NOT NULL,
    virtual_key_ref TEXT NOT NULL DEFAULT '',
    allowed_tools JSONB NOT NULL DEFAULT '[]'::jsonb
        CHECK (jsonb_typeof(allowed_tools) = 'array'),
    approval_required_tools JSONB NOT NULL DEFAULT '[]'::jsonb
        CHECK (jsonb_typeof(approval_required_tools) = 'array'),
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_mcp_profiles_tenant_name UNIQUE (account_id, project_id, name)
);

CREATE INDEX IF NOT EXISTS idx_mcp_profiles_tenant_enabled
    ON mcp_profiles (account_id, project_id, enabled, name);

-- Apply fail-closed tenant RLS immediately if the rls module's role already exists.
DO $$
DECLARE
    target_schema text := current_schema();
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'goagent_app') THEN
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %I.mcp_profiles TO goagent_app', target_schema);
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.mcp_profiles', target_schema);
        EXECUTE format(
            'CREATE POLICY tenant_isolation ON %I.mcp_profiles '
            'USING (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'') '
            'WITH CHECK (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'')',
            target_schema
        );
        EXECUTE format('ALTER TABLE %I.mcp_profiles ENABLE ROW LEVEL SECURITY', target_schema);
        EXECUTE format('ALTER TABLE %I.mcp_profiles FORCE ROW LEVEL SECURITY', target_schema);
    END IF;
END
$$;
