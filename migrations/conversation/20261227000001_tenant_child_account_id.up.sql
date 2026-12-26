-- Denormalize account_id onto conversation child & outbox tables so RLS
-- enforces tenant isolation with zero parent-table EXISTS joins and indexes
-- lead with account_id for multi-tenant locality and future partitioning.

ALTER TABLE agentos_messages
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_messages m
SET account_id = t.account_id
FROM agentos_threads t
WHERE m.thread_id = t.thread_id AND m.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_messages_account_thread
    ON agentos_messages (account_id, thread_id, created_at, message_id);

ALTER TABLE agentos_conversation_events
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_conversation_events e
SET account_id = t.account_id
FROM agentos_threads t
WHERE e.thread_id = t.thread_id AND e.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_conversation_events_account_thread
    ON agentos_conversation_events (account_id, thread_id, sequence);

ALTER TABLE agentos_conversation_event_outbox
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_conversation_event_outbox o
SET account_id = t.account_id
FROM agentos_threads t
WHERE o.thread_id = t.thread_id AND o.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_conversation_event_outbox_account
    ON agentos_conversation_event_outbox (account_id, available_at, created_at);

ALTER TABLE agentos_conversation_deferred_projections
    ADD COLUMN IF NOT EXISTS account_id text DEFAULT ''::text NOT NULL;

UPDATE agentos_conversation_deferred_projections d
SET account_id = t.account_id
FROM agentos_threads t
WHERE d.thread_id = t.thread_id AND d.account_id = '';

CREATE INDEX IF NOT EXISTS idx_agentos_conversation_deferred_account
    ON agentos_conversation_deferred_projections (account_id, thread_id, sequence);
