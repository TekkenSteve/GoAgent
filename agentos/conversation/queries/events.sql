-- name: InsertConversationEvent :exec
INSERT INTO agentos_conversation_events (
    thread_id, sequence, account_id, event_id, run_id, process_id, source_event_id,
    source_sequence, event_type, occurred_at, payload
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);

-- name: EnqueueConversationEventOutbox :exec
INSERT INTO agentos_conversation_event_outbox (thread_id, sequence, account_id)
VALUES ($1, $2, $3);

-- name: GetEventBySource :one
SELECT event_id, thread_id, run_id, process_id, sequence, source_event_id,
       source_sequence, event_type, occurred_at, payload
FROM agentos_conversation_events
WHERE thread_id = $1 AND source_event_id = $2;

-- name: GetStoredEvent :one
SELECT run_id, process_id, source_event_id, source_sequence, event_type, occurred_at, payload
FROM agentos_conversation_events
WHERE thread_id = $1 AND sequence = $2;

-- name: ListRecentEventsByThread :many
SELECT event_id, thread_id, run_id, process_id, sequence, source_event_id,
       source_sequence, event_type, occurred_at, payload
FROM (
    SELECT event_id, thread_id, run_id, process_id, sequence, source_event_id,
           source_sequence, event_type, occurred_at, payload
    FROM agentos_conversation_events
    WHERE thread_id = $1
    ORDER BY sequence DESC
    LIMIT $2
) recent
ORDER BY sequence ASC;

-- name: ListEventsAfterSequence :many
SELECT event_id, thread_id, run_id, process_id, sequence, source_event_id,
       source_sequence, event_type, occurred_at, payload
FROM agentos_conversation_events
WHERE thread_id = $1 AND sequence > $2
ORDER BY sequence ASC
LIMIT $3;
