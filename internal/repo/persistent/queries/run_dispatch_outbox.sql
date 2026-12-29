-- Run dispatch outbox: acceptance writes, dispatch completion drops, the
-- relay re-drives what remains. Claiming follows the run event outbox's
-- discipline: FOR UPDATE SKIP LOCKED keeps two relays off the same row, the
-- lease parks an in-flight row until it lapses, and readiness is ordered so
-- the oldest acceptance is re-driven first.

-- EnqueueRunDispatch records the acceptance's dispatch intent. The run id is
-- the identity: a replayed acceptance converges on the one row instead of
-- queueing a second dispatch.
-- name: EnqueueRunDispatch :execrows
INSERT INTO run_dispatch_outbox (run_id, account_id, project_id, spec)
VALUES (sqlc.arg(run_id), sqlc.arg(account_id), sqlc.arg(project_id), sqlc.arg(spec))
ON CONFLICT (run_id) DO NOTHING;

-- ClaimRunDispatches claims a batch and reads each claimed row's spec. The
-- lease is the claim: a row is not re-claimed until its lease lapses, so a
-- crash mid-redrive is covered by the lease expiring — at-least-once, never
-- at-most-once.
-- name: ClaimRunDispatches :many
WITH ready AS (
    SELECT o.run_id
    FROM run_dispatch_outbox o
    WHERE o.available_at <= NOW()
    ORDER BY o.available_at, o.run_id
    LIMIT sqlc.arg(batch_limit)
    FOR UPDATE OF o SKIP LOCKED
)
UPDATE run_dispatch_outbox AS o
SET available_at = NOW() + (sqlc.arg(lease_seconds)::float8 * INTERVAL '1 second'),
    updated_at = NOW()
FROM ready
WHERE o.run_id = ready.run_id
RETURNING o.run_id, o.spec, o.attempts, o.last_error;

-- CompleteRunDispatch drops the row whose dispatch settled. A row exists
-- exactly while its acceptance still owes a dispatch.
-- name: CompleteRunDispatch :execrows
DELETE FROM run_dispatch_outbox
WHERE run_id = sqlc.arg(run_id);

-- DeferRunDispatch records a failed redrive and parks the row behind the
-- supplied backoff. The backoff is the caller's: it knows whether the
-- failure was a lease-gated unknown (wait out the dispatch lease) or a
-- backend refusal.
-- name: DeferRunDispatch :execrows
UPDATE run_dispatch_outbox
SET attempts = sqlc.arg(attempts),
    last_error = sqlc.arg(last_error),
    available_at = NOW() + (sqlc.arg(backoff_seconds)::float8 * INTERVAL '1 second'),
    updated_at = NOW()
WHERE run_id = sqlc.arg(run_id);
