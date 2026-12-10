-- Drop GoAgent Control Plane schema objects.

DROP TABLE IF EXISTS agentos_artifact_schemas;
DROP TABLE IF EXISTS agentos_capabilities;
DROP TABLE IF EXISTS audit_logs;
DROP TABLE IF EXISTS artifacts;
DROP TABLE IF EXISTS plan_metric_samples;
DROP TABLE IF EXISTS plan_metric_checkpoints;
DROP TABLE IF EXISTS plan_commands;
DROP TABLE IF EXISTS plan_events;
DROP TABLE IF EXISTS plan_nodes;
DROP TABLE IF EXISTS plans;
DROP TABLE IF EXISTS agentos_run_event_outbox;
DROP TABLE IF EXISTS agentos_run_events;
DROP TABLE IF EXISTS run_dispatch_outbox;
DROP TABLE IF EXISTS run_commands;
DROP TABLE IF EXISTS run_attempts;
DROP TABLE IF EXISTS run_backend_index;

DROP FUNCTION IF EXISTS protect_agentos_run_events_append_only();
DROP FUNCTION IF EXISTS protect_artifacts_append_only();
DROP FUNCTION IF EXISTS protect_audit_logs_append_only();
DROP FUNCTION IF EXISTS protect_plan_command_identity();
DROP FUNCTION IF EXISTS protect_plan_events_append_only();
DROP FUNCTION IF EXISTS protect_plan_identity();
DROP FUNCTION IF EXISTS protect_plan_metric_samples_append_only();
DROP FUNCTION IF EXISTS protect_plan_node_identity();
DROP FUNCTION IF EXISTS protect_run_backend_ownership();
