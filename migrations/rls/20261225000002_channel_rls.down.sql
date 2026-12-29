-- Roll back IM Center channel RLS policies when rolling back the rls module.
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
    FOREACH tbl IN ARRAY channel_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
