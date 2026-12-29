DROP INDEX IF EXISTS idx_agentos_run_event_outbox_account;
ALTER TABLE agentos_run_event_outbox DROP COLUMN IF EXISTS account_id;

DROP INDEX IF EXISTS idx_agentos_run_events_account_run;
ALTER TABLE agentos_run_events DROP COLUMN IF EXISTS account_id;

DROP INDEX IF EXISTS idx_plan_nodes_account_plan;
ALTER TABLE plan_nodes DROP COLUMN IF EXISTS account_id;
