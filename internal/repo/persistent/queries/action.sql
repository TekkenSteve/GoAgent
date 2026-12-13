-- Governed actions: spec and status projections with idempotent status
-- updates, the same shape as worksets (see queries/workset.sql).

-- InsertGovernedAction persists a new action projection and returns the
-- stored status document.
-- name: InsertGovernedAction :one
INSERT INTO governed_actions (
    action_id, account_id, project_id, process_id,
    resource_kind, resource_id, kind, lifecycle_state, idempotency_key,
    spec_json, status_json, requested_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
RETURNING status_json;

-- GetGovernedActionByID loads an action's spec and status documents by id.
-- name: GetGovernedActionByID :one
SELECT spec_json, status_json
FROM governed_actions
WHERE action_id = $1;

-- GetGovernedActionByIdempotencyKey resolves an action through its
-- tenant-scoped registration key, so a replayed create finds the original.
-- name: GetGovernedActionByIdempotencyKey :one
SELECT spec_json, status_json
FROM governed_actions
WHERE account_id = $1 AND project_id = $2 AND idempotency_key = $3;

-- GetGovernedActionStatusUpdate loads the status a prior idempotent update
-- stored.
-- name: GetGovernedActionStatusUpdate :one
SELECT status_json
FROM governed_action_status_updates
WHERE action_id = $1 AND account_id = $2 AND project_id = $3 AND idempotency_key = $4;

-- ClaimGovernedActionStatusUpdate inserts an update's claim; ON CONFLICT DO
-- NOTHING plus RETURNING means no row comes back when the key already
-- exists, and the caller then reads the stored status instead.
-- name: ClaimGovernedActionStatusUpdate :one
INSERT INTO governed_action_status_updates (action_id, account_id, project_id, idempotency_key, status_json)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (account_id, project_id, action_id, idempotency_key) DO NOTHING
RETURNING status_json;

-- LockGovernedActionProjection serializes transitions before wall-clock deadline checks.
-- name: LockGovernedActionProjection :one
SELECT action_id FROM governed_actions
WHERE action_id = sqlc.arg(action_id) AND account_id = sqlc.arg(account_id) AND project_id = sqlc.arg(project_id)
FOR UPDATE;

-- CompareAndSwapGovernedActionProjection atomically checks the complete prior document.
-- The deadline uses database wall time after lock acquisition, not a client timestamp.
-- name: CompareAndSwapGovernedActionProjection :execrows
UPDATE governed_actions
SET lifecycle_state = sqlc.arg(lifecycle_state), status_json = sqlc.arg(status_json), updated_at = sqlc.arg(updated_at)
WHERE action_id = sqlc.arg(action_id) AND account_id = sqlc.arg(account_id) AND project_id = sqlc.arg(project_id)
  AND status_json = sqlc.arg(expected_status)::jsonb
  AND lifecycle_state NOT IN ('executed', 'failed', 'canceled')
  AND (NOT sqlc.arg(resolve_approval)::boolean OR (
    lifecycle_state = 'waiting_approval' AND status_json->>'approval_state' = 'pending'
    AND (COALESCE((spec_json->>'approval_timeout_seconds')::bigint, 0) <= 0
      OR updated_at + make_interval(secs => (spec_json->>'approval_timeout_seconds')::bigint) > clock_timestamp())
  ));

-- ListGovernedActions pages action statuses newest-first inside a tenant,
-- with the same empty-string-means-absent filters as ListWorksets.
-- name: ListGovernedActions :many
SELECT status_json
FROM governed_actions
WHERE account_id = $1
  AND project_id = $2
  AND (sqlc.arg(process_id)::text = '' OR process_id = sqlc.arg(process_id)::text)
  AND (sqlc.arg(resource_kind)::text = '' OR (resource_kind = sqlc.arg(resource_kind)::text AND resource_id = sqlc.arg(resource_id)))
  AND (sqlc.arg(kind)::text = '' OR kind = sqlc.arg(kind)::text)
  AND (sqlc.arg(lifecycle_state)::text = '' OR lifecycle_state = sqlc.arg(lifecycle_state)::text)
ORDER BY updated_at DESC, action_id ASC
LIMIT sqlc.narg(row_limit)::bigint;

-- ListGovernedActionsApprovalExpired sweeps actions still waiting for
-- approval past their configured deadline. No tenant filter: the expiry
-- sweep is a system concern. The deadline anchors on updated_at — the moment
-- the action entered waiting_approval, since no transition touches a waiting
-- action without leaving that state — and the timeout lives in the spec
-- document the projection row stores.
-- name: ListGovernedActionsApprovalExpired :many
SELECT action_id, account_id, project_id, spec_json, status_json
FROM governed_actions
WHERE lifecycle_state = 'waiting_approval'
  AND COALESCE((spec_json->>'approval_timeout_seconds')::bigint, 0) > 0
  AND updated_at + make_interval(secs => COALESCE((spec_json->>'approval_timeout_seconds')::bigint, 0)) <= $1
ORDER BY updated_at ASC, action_id ASC
LIMIT $2;

-- ExpireGovernedApproval conditionally cancels one expired action: the write
-- applies only while the action still waits for approval past its deadline,
-- so a concurrent human decision always wins over the sweep. Zero affected
-- rows means the precondition no longer held.
-- name: ExpireGovernedApproval :execrows
UPDATE governed_actions
SET lifecycle_state = sqlc.arg(lifecycle_state), status_json = sqlc.arg(status_json), updated_at = sqlc.arg(updated_at)
WHERE action_id = sqlc.arg(action_id)
  AND account_id = sqlc.arg(account_id) AND project_id = sqlc.arg(project_id)
  AND status_json = sqlc.arg(expected_status)::jsonb
  AND status_json->>'approval_state' = 'pending'
  AND lifecycle_state = 'waiting_approval'
  AND COALESCE((spec_json->>'approval_timeout_seconds')::bigint, 0) > 0
  AND updated_at + make_interval(secs => COALESCE((spec_json->>'approval_timeout_seconds')::bigint, 0)) <= sqlc.arg(updated_at);
