-- Apply fail-closed tenant RLS to IM Center channel tables when installed.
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
        END IF;
    END LOOP;

    IF to_regclass(format('%I.channel_audit_events', target_schema)) IS NOT NULL THEN
        EXECUTE format('REVOKE UPDATE, DELETE, TRUNCATE ON %I.channel_audit_events FROM goagent_app', target_schema);
        EXECUTE format('GRANT SELECT, INSERT ON %I.channel_audit_events TO goagent_app', target_schema);
    END IF;
END
$$;
