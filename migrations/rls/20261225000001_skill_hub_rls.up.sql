-- Apply fail-closed tenant RLS to Skill Hub catalog tables when installed.
-- Global rows are readable by authenticated tenant sessions; writes stay strictly
-- scoped to app.account_id or app.tenant_mode = 'system'.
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
    FOREACH tbl IN ARRAY skill_tables LOOP
        IF to_regclass(format('%I.%I', target_schema, tbl)) IS NOT NULL THEN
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
        END IF;
    END LOOP;
END
$$;
