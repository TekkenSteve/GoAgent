-- name: InsertDeferredProjection :exec
INSERT INTO agentos_conversation_deferred_projections (thread_id, sequence, account_id, run_id, event_type)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (thread_id, sequence) DO NOTHING;

-- name: ListNextDeferredProjections :many
SELECT d.thread_id, d.sequence, d.run_id, d.event_type
FROM agentos_conversation_deferred_projections d
WHERE NOT EXISTS (
    SELECT 1
    FROM agentos_conversation_runs r
    WHERE r.thread_id = d.thread_id AND r.status = 'running'
)
ORDER BY d.thread_id, d.sequence
LIMIT $1;

-- name: DeleteDeferredProjection :exec
DELETE FROM agentos_conversation_deferred_projections
WHERE thread_id = $1 AND sequence = $2;

-- name: IncrementDeferredProjectionAttempts :exec
UPDATE agentos_conversation_deferred_projections
SET attempts = attempts + 1
WHERE thread_id = $1 AND sequence = $2;
