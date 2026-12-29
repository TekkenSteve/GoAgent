-- Denormalize account_id onto control-plane child & outbox tables so RLS
-- enforces tenant isolation with zero parent-table EXISTS joins and indexes
-- lead with account_id for multi-tenant locality.

ALTER TABLE plan_nodes
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE plan_nodes n
SET account_id = p.account_id
FROM plans p
WHERE n.plan_id = p.plan_id AND n.account_id = '';

CREATE INDEX IF NOT EXISTS idx_plan_nodes_account_plan
    ON plan_nodes (account_id, plan_id, node_id);

ALTER TABLE agentos_run_events
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_run_events e
SET account_id = b.account_id
FROM run_backend_index b
WHERE e.run_id = b.run_id AND e.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_run_events_account_run
    ON agentos_run_events (account_id, run_id, sequence);

ALTER TABLE agentos_run_event_outbox
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_run_event_outbox o
SET account_id = e.account_id
FROM agentos_run_events e
WHERE o.run_id = e.run_id AND o.sequence = e.sequence AND o.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_run_event_outbox_account
    ON agentos_run_event_outbox (account_id, available_at, run_id, sequence);
