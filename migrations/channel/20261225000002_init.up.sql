-- Optional IM Center governance module (module: channel).
--
-- Owns IM bot instances, fine-grained group/DM bindings, idempotent IM-to-thread
-- links, and an append-only immutable audit log. Zero foreign keys, zero public.
-- schema qualifiers.

CREATE TABLE IF NOT EXISTS channel_instances (
    instance_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    platform TEXT NOT NULL
        CHECK (platform IN ('feishu', 'dingtalk', 'wecom', 'qq', 'slack', 'discord', 'telegram', 'whatsapp', 'line', 'custom')),
    bot_name TEXT NOT NULL,
    gateway_kind TEXT NOT NULL DEFAULT 'koishi_satori'
        CHECK (gateway_kind IN ('koishi_satori', 'octop_gateway', 'custom')),
    gateway_endpoint TEXT NOT NULL DEFAULT '',
    external_bot_id TEXT NOT NULL DEFAULT '',
    rate_limit_rpm INTEGER NOT NULL DEFAULT 60 CHECK (rate_limit_rpm >= 0),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_channel_instances_tenant_bot UNIQUE (account_id, project_id, platform, bot_name)
);

CREATE INDEX IF NOT EXISTS idx_channel_instances_tenant
    ON channel_instances (account_id, project_id, enabled, platform);

CREATE TABLE IF NOT EXISTS channel_bindings (
    binding_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    chat_scope TEXT NOT NULL
        CHECK (chat_scope IN ('group', 'dm', 'any')),
    external_chat_id TEXT NOT NULL DEFAULT '*',
    trigger_mode TEXT NOT NULL DEFAULT 'mention'
        CHECK (trigger_mode IN ('mention', 'prefix', 'all')),
    trigger_prefix TEXT NOT NULL DEFAULT '',
    allowed_user_ids JSONB NOT NULL DEFAULT '[]'::jsonb
        CHECK (jsonb_typeof(allowed_user_ids) = 'array'),
    target_backend_kind TEXT NOT NULL
        CHECK (target_backend_kind IN ('http', 'grpc', 'dsh', 'temporal_external')),
    target_backend_name TEXT NOT NULL,
    agent_id TEXT NOT NULL DEFAULT '',
    model_ref TEXT NOT NULL DEFAULT '',
    mcp_profile_id TEXT NOT NULL DEFAULT '',
    system_prompt TEXT NOT NULL DEFAULT '',
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_channel_bindings_route UNIQUE (account_id, project_id, instance_id, chat_scope, external_chat_id)
);

CREATE INDEX IF NOT EXISTS idx_channel_bindings_lookup
    ON channel_bindings (account_id, instance_id, enabled, chat_scope, external_chat_id);

CREATE TABLE IF NOT EXISTS channel_thread_links (
    link_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    external_chat_id TEXT NOT NULL,
    external_thread_id TEXT NOT NULL DEFAULT '',
    thread_id TEXT NOT NULL,
    active_run_id TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_channel_thread_links_ext UNIQUE (account_id, instance_id, external_chat_id, external_thread_id)
);

CREATE TABLE IF NOT EXISTS channel_audit_events (
    event_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    instance_id TEXT NOT NULL DEFAULT '',
    binding_id TEXT NOT NULL DEFAULT '',
    platform TEXT NOT NULL DEFAULT '',
    chat_scope TEXT NOT NULL DEFAULT '',
    external_chat_id TEXT NOT NULL DEFAULT '',
    external_user_id TEXT NOT NULL DEFAULT '',
    event_kind TEXT NOT NULL
        CHECK (event_kind IN ('inbound_message', 'approval_callback')),
    decision TEXT NOT NULL
        CHECK (decision IN (
            'dispatched',
            'ignored_trigger',
            'denied_instance',
            'denied_unbound',
            'denied_authz',
            'denied_rate_limit',
            'approval_approved',
            'approval_rejected',
            'error'
        )),
    reason TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL DEFAULT '',
    action_id TEXT NOT NULL DEFAULT '',
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(metadata) = 'object'),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_channel_audit_events_tenant_time
    ON channel_audit_events (account_id, project_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_channel_audit_events_decision
    ON channel_audit_events (account_id, project_id, decision, created_at DESC);

-- Append-only immutability guard for channel_audit_events (pure security invariant).
CREATE OR REPLACE FUNCTION channel_audit_events_immutable()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'channel_audit_events is append-only and immutable';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_channel_audit_events_immutable ON channel_audit_events;
CREATE TRIGGER trg_channel_audit_events_immutable
    BEFORE UPDATE OR DELETE ON channel_audit_events
    FOR EACH ROW EXECUTE FUNCTION channel_audit_events_immutable();

-- Apply fail-closed tenant RLS immediately if goagent_app already exists.
DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    channel_tables text[] := ARRAY[
        'channel_instances',
        'channel_bindings',
        'channel_thread_links',
        'channel_audit_events'
    ];
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'goagent_app') THEN
        FOREACH tbl IN ARRAY channel_tables LOOP
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %I.%I TO goagent_app', target_schema, tbl);
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY tenant_isolation ON %I.%I '
                'USING (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'') '
                'WITH CHECK (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END LOOP;

        EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON %I.channel_audit_events FROM goagent_app', target_schema);
        EXECUTE format('GRANT SELECT, INSERT ON %I.channel_audit_events TO goagent_app', target_schema);
    END IF;
END
$$;
