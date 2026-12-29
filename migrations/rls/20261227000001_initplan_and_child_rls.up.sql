-- Upgrade RLS across every installed table in current_schema() following
-- PostgreSQL / Supabase / Citus / Nile multi-tenant best practices:
--
--   1. Wrap current_setting(...) in a scalar subselect (SELECT current_setting(...))
--      so the planner evaluates it once per statement as an InitPlan instead of
--      re-invoking per row.
--   2. Protect all 7 denormalized tenant child & outbox tables directly via their
--      own account_id column (zero parent-table EXISTS joins).
--   3. Protect cluster-wide shared catalogs (agentos_capabilities,
--      agentos_artifact_schemas) as Nile-style Shared Tables: readable by any
--      marked tenant or system session, writable strictly by system mode.
--   4. Lock deprecated legacy tables (agent_versions, agentos_tool_idempotency)
--      to system-only access (fail closed for all tenant sessions).

DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    strict_tenant_tables text[] := ARRAY[
        'agentos_conversation_deferred_projections',
        'agentos_conversation_event_outbox',
        'agentos_conversation_events',
        'agentos_conversation_runs',
        'agentos_messages',
        'agentos_run_event_outbox',
        'agentos_run_events',
        'agentos_threads',
        'agents',
        'artifacts',
        'audit_logs',
        'channel_audit_events',
        'channel_bindings',
        'channel_instances',
        'channel_thread_links',
        'governed_action_status_updates',
        'governed_actions',
        'ledger_entries',
        'mcp_profiles',
        'plan_commands',
        'plan_events',
        'plan_metric_checkpoints',
        'plan_metric_samples',
        'plan_nodes',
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
    global_read_tenant_write_tables text[] := ARRAY[
        'skill_packages',
        'skill_versions',
        'skill_bindings'
    ];
    shared_catalog_tables text[] := ARRAY[
        'agentos_capabilities',
        'agentos_artifact_schemas'
    ];
    system_only_tables text[] := ARRAY[
        'agent_versions',
        'agentos_tool_idempotency'
    ];
BEGIN
    FOREACH tbl IN ARRAY strict_tenant_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY tenant_isolation ON %I.%I '
                'USING (account_id::text = (SELECT current_setting(''app.account_id'', true)) '
                '       OR (SELECT current_setting(''app.tenant_mode'', true)) = ''system'') '
                'WITH CHECK (account_id::text = (SELECT current_setting(''app.account_id'', true)) '
                '            OR (SELECT current_setting(''app.tenant_mode'', true)) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;

    FOREACH tbl IN ARRAY global_read_tenant_write_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY tenant_isolation ON %I.%I '
                'USING (scope = ''global'' '
                '       OR account_id::text = (SELECT current_setting(''app.account_id'', true)) '
                '       OR (SELECT current_setting(''app.tenant_mode'', true)) = ''system'') '
                'WITH CHECK (account_id::text = (SELECT current_setting(''app.account_id'', true)) '
                '            OR (SELECT current_setting(''app.tenant_mode'', true)) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;

    FOREACH tbl IN ARRAY shared_catalog_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS shared_catalog_read ON %I.%I', target_schema, tbl);
            EXECUTE format('DROP POLICY IF EXISTS shared_catalog_write ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY shared_catalog_read ON %I.%I FOR SELECT '
                'USING (COALESCE((SELECT current_setting(''app.account_id'', true)), '''') <> '''' '
                '       OR (SELECT current_setting(''app.tenant_mode'', true)) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format(
                'CREATE POLICY shared_catalog_write ON %I.%I FOR ALL '
                'USING ((SELECT current_setting(''app.tenant_mode'', true)) = ''system'') '
                'WITH CHECK ((SELECT current_setting(''app.tenant_mode'', true)) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;

    FOREACH tbl IN ARRAY system_only_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS system_only ON %I.%I', target_schema, tbl);
            EXECUTE format(
                'CREATE POLICY system_only ON %I.%I FOR ALL '
                'USING ((SELECT current_setting(''app.tenant_mode'', true)) = ''system'') '
                'WITH CHECK ((SELECT current_setting(''app.tenant_mode'', true)) = ''system'')',
                target_schema, tbl
            );
            EXECUTE format('ALTER TABLE %I.%I ENABLE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I FORCE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
