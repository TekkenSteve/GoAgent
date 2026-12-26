-- Revert child/shared/system-only policies added by 20261227000001.
-- Earlier rls migrations (20261209000001..20261225000002) remain responsible
-- for the original tenant-table policies and role teardown on full down.

DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    child_tables text[] := ARRAY[
        'agentos_conversation_deferred_projections',
        'agentos_conversation_event_outbox',
        'agentos_conversation_events',
        'agentos_messages',
        'agentos_run_event_outbox',
        'agentos_run_events',
        'plan_nodes'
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
    FOREACH tbl IN ARRAY child_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;

    FOREACH tbl IN ARRAY shared_catalog_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS shared_catalog_read ON %I.%I', target_schema, tbl);
            EXECUTE format('DROP POLICY IF EXISTS shared_catalog_write ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;

    FOREACH tbl IN ARRAY system_only_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS system_only ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
