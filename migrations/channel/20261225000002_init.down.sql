DROP TRIGGER IF EXISTS trg_channel_audit_events_immutable ON channel_audit_events;
DROP FUNCTION IF EXISTS channel_audit_events_immutable();

DROP INDEX IF EXISTS idx_channel_audit_events_decision;
DROP INDEX IF EXISTS idx_channel_audit_events_tenant_time;
DROP TABLE IF EXISTS channel_audit_events;

DROP TABLE IF EXISTS channel_thread_links;

DROP INDEX IF EXISTS idx_channel_bindings_lookup;
DROP TABLE IF EXISTS channel_bindings;

DROP INDEX IF EXISTS idx_channel_instances_tenant;
DROP TABLE IF EXISTS channel_instances;
