-- Run command acceptance and settlement. The (run, key) partial unique index
-- is the claim: INSERT ... ON CONFLICT DO NOTHING means exactly one accept per
-- stated intent, and the guarded UPDATEs mean a settled command cannot be
-- rewritten late.

-- AcceptRunCommand inserts the durable intent. Zero rows means a command
-- already exists for this (run, key) — the caller reads it and reconciles.
-- Unkeyed requests carry '' and never conflict (the partial index excludes
-- them), so each is the distinct intent it is.
-- name: AcceptRunCommand :execrows
INSERT INTO run_commands (
    command_id, run_id, account_id, project_id,
    operation, state, idempotency_key, actor_id
)
VALUES ($1, $2, $3, $4, $5, 'accepted', $6, $7)
ON CONFLICT DO NOTHING;

-- GetRunCommand loads one command row.
-- name: GetRunCommand :one
SELECT command_id, run_id, operation, state, idempotency_key, reason,
       actor_id, requested_at, delivered_at, settled_at, updated_at
FROM run_commands
WHERE command_id = $1;

-- ListRunCommands loads a run's commands oldest-first.
-- name: ListRunCommands :many
SELECT command_id, run_id, operation, state, idempotency_key, reason,
       actor_id, requested_at, delivered_at, settled_at, updated_at
FROM run_commands
WHERE run_id = $1
ORDER BY requested_at ASC, command_id ASC;

-- ListRunCommandsInState loads a run's commands in one state — the
-- observation path reads the delivered ones it may settle.
-- name: ListRunCommandsInState :many
SELECT command_id, run_id, operation, state, idempotency_key, reason,
       actor_id, requested_at, delivered_at, settled_at, updated_at
FROM run_commands
WHERE run_id = $1
  AND state = $2
ORDER BY requested_at ASC, command_id ASC;

-- MarkRunCommandDelivered moves an accepted command to delivered. The state
-- guard is the protocol: a refused or failed command cannot be delivered
-- late, and a duplicate delivery settles idempotently.
-- name: MarkRunCommandDelivered :execrows
UPDATE run_commands
SET state = 'delivered',
    delivered_at = COALESCE(delivered_at, NOW()),
    updated_at = NOW()
WHERE command_id = $1
  AND state IN ('accepted', 'delivered');

-- MarkRunCommandUnsupported records a capability refusal. Idempotent on its
-- own terminal state.
-- name: MarkRunCommandUnsupported :execrows
UPDATE run_commands
SET state = 'unsupported',
    reason = $2,
    settled_at = COALESCE(settled_at, NOW()),
    updated_at = NOW()
WHERE command_id = $1
  AND state IN ('accepted', 'unsupported');

-- MarkRunCommandFailed records a failed handoff. Idempotent on its own
-- terminal state.
-- name: MarkRunCommandFailed :execrows
UPDATE run_commands
SET state = 'failed',
    reason = $2,
    settled_at = COALESCE(settled_at, NOW()),
    updated_at = NOW()
WHERE command_id = $1
  AND state IN ('accepted', 'failed');

-- MarkRunCommandEffectObserved settles a delivered command whose effect the
-- backend's observable state showed. Only observation reaches it; a
-- duplicate observation settles idempotently.
-- name: MarkRunCommandEffectObserved :execrows
UPDATE run_commands
SET state = 'effect_observed',
    settled_at = COALESCE(settled_at, NOW()),
    updated_at = NOW()
WHERE command_id = $1
  AND state IN ('delivered', 'effect_observed');
