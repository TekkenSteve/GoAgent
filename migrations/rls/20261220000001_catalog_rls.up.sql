-- Apply fail-closed tenant RLS to catalog tables when the catalog module is installed.
DO $$
DECLARE
    target_schema text := current_schema();
    tbl text;
    catalog_tables text[] := ARRAY[
        'mcp_profiles'
    ];
BEGIN
    FOREACH tbl IN ARRAY catalog_tables LOOP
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
END
$$;
