DROP INDEX IF EXISTS idx_skill_bindings_resolve;
DROP TABLE IF EXISTS skill_bindings;

DROP INDEX IF EXISTS idx_skill_versions_sha256;
DROP INDEX IF EXISTS idx_skill_versions_skill_created;
DROP TABLE IF EXISTS skill_versions;

DROP INDEX IF EXISTS idx_skill_packages_tenant_scope;
DROP TABLE IF EXISTS skill_packages;
