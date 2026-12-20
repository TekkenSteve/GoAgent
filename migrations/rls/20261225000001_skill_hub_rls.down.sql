-- Roll back Skill Hub RLS policies when rolling back the rls module.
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
            EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON %I.%I', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I NO FORCE ROW LEVEL SECURITY', target_schema, tbl);
            EXECUTE format('ALTER TABLE %I.%I DISABLE ROW LEVEL SECURITY', target_schema, tbl);
        END IF;
    END LOOP;
END
$$;
