-- Run attempt claims and receipts. The attempt id is the claim: INSERT ...
-- ON CONFLICT DO NOTHING means exactly one writer claims a dispatch, and the
-- guarded UPDATEs mean a settled attempt cannot be overwritten late.

-- ClaimRunAttempt inserts the dispatch intent. Zero rows means the attempt
-- already exists — the caller reads it and reconciles; it never re-dispatches
-- blindly.
-- name: ClaimRunAttempt :execrows
INSERT INTO run_attempts (
    attempt_id, run_id, account_id, project_id,
    backend_kind, backend_name, dispatch_state
)
VALUES ($1, $2, $3, $4, $5, $6, 'dispatching')
ON CONFLICT (attempt_id) DO NOTHING;

-- ReclaimFailedRunAttempt moves a definitively refused attempt back to
-- dispatching so the same identity is re-dispatched. The WHERE guard keeps
-- every other state untouched: started/dispatching/unknown attempts are not
-- claimable.
-- name: ReclaimFailedRunAttempt :execrows
UPDATE run_attempts
SET dispatch_state = 'dispatching',
    backend_task_id = '',
    receipt_at = NULL,
    updated_at = NOW()
WHERE attempt_id = $1
  AND dispatch_state = 'failed';

-- GetRunAttempt loads one attempt row.
-- name: GetRunAttempt :one
SELECT attempt_id, run_id, backend_kind, backend_name, dispatch_state,
       backend_task_id, dispatched_at, receipt_at, updated_at
FROM run_attempts
WHERE attempt_id = $1;

-- ListRunAttempts loads a run's attempts oldest-first: attempt ids derive
-- from the run id and a dispatch ordinal, so lexical order is dispatch order.
-- name: ListRunAttempts :many
SELECT attempt_id, run_id, backend_kind, backend_name, dispatch_state,
       backend_task_id, dispatched_at, receipt_at, updated_at
FROM run_attempts
WHERE run_id = $1
ORDER BY attempt_id ASC;

-- RecordRunAttemptReceipt settles a dispatching or unknown attempt as
-- started. The state guard is the protocol: a failed attempt cannot be
-- started by a late receipt. A receipt for an already-started attempt is the
-- same fact twice (the dispatcher and a reconciler can both hold it), so it
-- is idempotent — the CASE and COALESCE keep the first task id and receipt
-- time rather than letting the later writer move them.
-- name: RecordRunAttemptReceipt :execrows
UPDATE run_attempts
SET dispatch_state = 'started',
    backend_task_id = CASE
        WHEN sqlc.arg(backend_task_id)::text = '' THEN backend_task_id
        ELSE sqlc.arg(backend_task_id)::text
    END,
    receipt_at = COALESCE(receipt_at, NOW()),
    updated_at = NOW()
WHERE attempt_id = sqlc.arg(attempt_id)
  AND dispatch_state IN ('dispatching', 'unknown', 'started');

-- RecordRunAttemptFailed settles a dispatching attempt as definitively
-- refused before any execution existed. A probe-confirmed absence resolves an
-- unknown attempt the same way — the outcome is settled, only late. A
-- duplicate failure for an already-failed attempt is the same fact twice and
-- settles idempotently.
-- name: RecordRunAttemptFailed :execrows
UPDATE run_attempts
SET dispatch_state = 'failed',
    updated_at = NOW()
WHERE attempt_id = sqlc.arg(attempt_id)
  AND dispatch_state IN ('dispatching', 'unknown');

-- RecordRunAttemptUnknown settles a dispatching attempt as explicitly
-- unresolved: the dispatch may have reached the backend and nothing
-- established otherwise. A duplicate unknown is the same fact twice.
-- name: RecordRunAttemptUnknown :execrows
UPDATE run_attempts
SET dispatch_state = 'unknown',
    updated_at = NOW()
WHERE attempt_id = sqlc.arg(attempt_id)
  AND dispatch_state = 'dispatching';
