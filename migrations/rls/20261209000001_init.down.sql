-- Revert tenant isolation backstop cleanly for whichever module tables exist
-- in current_schema().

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
    FOREACH tbl IN ARRAY tenant_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
        END IF;
    END LOOP;

    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'goagent_app') THEN
        EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I REVOKE SELECT, INSERT, UPDATE, DELETE ON TABLES FROM goagent_app', target_schema);
        EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA %I REVOKE USAGE, SELECT ON SEQUENCES FROM goagent_app', target_schema);
        EXECUTE format('REVOKE SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA %I FROM goagent_app', target_schema);
        EXECUTE format('REVOKE USAGE, SELECT ON ALL SEQUENCES IN SCHEMA %I FROM goagent_app', target_schema);
        EXECUTE format('REVOKE USAGE ON SCHEMA %I FROM goagent_app', target_schema);

        BEGIN
            DROP ROLE IF EXISTS goagent_app;
        EXCEPTION
            WHEN dependent_objects_still_exist THEN
                -- Another schema or database in this cluster still grants to goagent_app.
                NULL;
        END;
    END IF;
END
$$;
