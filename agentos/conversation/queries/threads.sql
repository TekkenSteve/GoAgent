-- name: LockThreadForUpdate :one
SELECT account_id, project_id
FROM agentos_threads
WHERE thread_id = $1
FOR UPDATE;

-- name: InsertThread :exec
INSERT INTO agentos_threads (thread_id, account_id, project_id, created_at, updated_at)
VALUES ($1, $2, $3, $4, $4);

-- name: AllocateThreadSequence :one
UPDATE agentos_threads
SET next_sequence = next_sequence + 1, updated_at = $2
WHERE thread_id = $1
RETURNING next_sequence;

-- name: GetThreadSnapshotHeader :one
SELECT next_sequence, updated_at
FROM agentos_threads
WHERE thread_id = $1 AND account_id = $2 AND project_id = $3;

-- name: ThreadExistsForTenant :one
SELECT EXISTS(
    SELECT 1
    FROM agentos_threads
    WHERE thread_id = $1 AND account_id = $2 AND project_id = $3
)::boolean;
