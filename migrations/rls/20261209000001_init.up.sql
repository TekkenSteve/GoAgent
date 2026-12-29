-- Fail-closed tenant isolation backstop (module: rls).
--
-- Dynamically enables row-level security ONLY on tenant-keyed tables that are
-- currently installed in current_schema(), so hosts that install a subset of
-- modules (e.g. control + conversation, or control + governance) can still
-- enable RLS cleanly without installing unused modules.
--
-- Session contract (docs/architecture/rls-tenant-isolation.md):
--   app.account_id  text  -- tenant a connection acts for
--   app.tenant_mode text  -- 'system' for cross-tenant platform loops
--
-- Both GUCs unset => every predicate evaluates to NULL => fail closed.

-- pg_authid (roles) is cluster-scoped while pg_advisory_xact_lock is
-- database-scoped; catch duplicate_object / unique_violation so parallel
-- migrations across databases on a fresh cluster remain idempotent.
DO $$
BEGIN
    CREATE ROLE goagent_app LOGIN;
EXCEPTION
    WHEN duplicate_object OR unique_violation THEN
        NULL;
END
$$;

DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    tenant_tables text[] := ARRAY[
        'agentos_conversation_runs',
        'agentos_threads',
        'agents',
        'artifacts',
        'audit_logs',
        'governed_action_status_updates',
        'governed_actions',
        'ledger_entries',
        'plan_commands',
        'plan_events',
        'plan_metric_checkpoints',
        'plan_metric_samples',
        'plans',
        'process_events',
        'process_status_updates',
        'processes',
        'run_attempts',
        'run_backend_index',
        'run_commands',
        'run_dispatch_outbox',
        'usage_facts',
        'workflow_templates',
        'workset_chunk_results',
        'workset_status_updates',
        'worksets'
    ];
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA %I TO goagent_app', target_schema);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA %I TO goagent_app', target_schema);
    EXECUTE format('GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %I TO goagent_app', target_schema);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO goagent_app', target_schema);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I GRANT USAGE, SELECT ON SEQUENCES TO goagent_app', target_schema);

    IF to_regclass(format('%I.usage_facts', target_schema)) IS NOT NULL THEN
        EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON %I.usage_facts FROM goagent_app', target_schema);
        EXECUTE format('GRANT SELECT, INSERT ON %I.usage_facts TO goagent_app', target_schema);
    END IF;

    FOREACH tbl IN ARRAY tenant_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY tenant_isolation ON %I.%I '
                'USING (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'') '
                'WITH CHECK (account_id::text = current_setting(''app.account_id'', true) OR current_setting(''app.tenant_mode'', true) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
