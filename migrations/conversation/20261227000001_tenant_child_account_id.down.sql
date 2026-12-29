DROP INDEX IF EXISTS idx_agentos_conversation_deferred_account;
ALTER TABLE agentos_conversation_deferred_projections DROP COLUMN IF EXISTS account_id;

DROP INDEX IF EXISTS idx_agentos_conversation_event_outbox_account;
ALTER TABLE agentos_conversation_event_outbox DROP COLUMN IF EXISTS account_id;

DROP INDEX IF EXISTS idx_agentos_conversation_events_account_thread;
ALTER TABLE agentos_conversation_events DROP COLUMN IF EXISTS account_id;

DROP INDEX IF EXISTS idx_agentos_messages_account_thread;
ALTER TABLE agentos_messages DROP COLUMN IF EXISTS account_id;
