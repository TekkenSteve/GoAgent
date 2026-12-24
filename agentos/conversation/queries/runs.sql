-- name: GetPendingInterrupt :one
SELECT parent.interrupt
FROM agentos_conversation_runs parent
WHERE parent.thread_id = $1
  AND parent.status = 'interrupted'
  AND NOT EXISTS (
      SELECT 1
      FROM agentos_conversation_runs resumed
      WHERE resumed.thread_id = parent.thread_id
        AND resumed.resume_interrupt_id = parent.interrupt->>'interrupt_id'
  )
ORDER BY completed_at DESC, created_at DESC
LIMIT 1;

-- name: GetRunByIdempotency :one
SELECT run_id, thread_id, process_id, account_id, project_id, status, outcome,
       interrupt, error_code, error_message, created_at, started_at, completed_at,
       last_source_sequence
FROM agentos_conversation_runs
WHERE thread_id = $1 AND idempotency_key = $2;

-- name: LockRunForUpdate :one
SELECT run_id, thread_id, process_id, account_id, project_id, status, outcome,
       interrupt, error_code, error_message, created_at, started_at, completed_at,
       last_source_sequence
FROM agentos_conversation_runs
WHERE run_id = $1
FOR UPDATE;

-- name: ListRunsByThread :many
SELECT run_id, thread_id, process_id, account_id, project_id, status, outcome,
       interrupt, error_code, error_message, created_at, started_at, completed_at,
       last_source_sequence
FROM agentos_conversation_runs
WHERE thread_id = $1
ORDER BY created_at ASC, run_id ASC;

-- name: InsertConversationRun :execrows
INSERT INTO agentos_conversation_runs (
    run_id, thread_id, process_id, account_id, project_id, status,
    idempotency_key, resume_interrupt_id, metadata, created_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
ON CONFLICT (thread_id, idempotency_key) DO NOTHING;

-- name: MarkRunRunning :exec
UPDATE agentos_conversation_runs
SET status = 'running', started_at = $2
WHERE run_id = $1;

-- name: MarkRunError :exec
UPDATE agentos_conversation_runs
SET status = 'error', error_code = $2, error_message = $3, completed_at = $4
WHERE run_id = $1;

-- name: FinishRun :exec
UPDATE agentos_conversation_runs
SET status = $2,
    outcome = $3,
    interrupt = $4,
    completed_at = $5,
    error_code = $6,
    error_message = $7
WHERE run_id = $1;

-- name: AdvanceRunCursor :exec
UPDATE agentos_conversation_runs
SET last_source_sequence = $2, last_activity_at = $3
WHERE run_id = $1;

-- name: ListExpiredRunningRuns :many
SELECT run_id, thread_id, process_id, account_id, project_id
FROM agentos_conversation_runs
WHERE status = 'running' AND last_activity_at < $1
ORDER BY last_activity_at
LIMIT $2
FOR UPDATE SKIP LOCKED;
