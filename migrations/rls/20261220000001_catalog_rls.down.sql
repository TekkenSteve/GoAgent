-- Roll back catalog table RLS policies when rolling back the rls module.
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
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
