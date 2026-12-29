package control

import (
	"strconv"
	"time"
)

// Attempt dispatch states — the lifecycle of one actual dispatch, as the
// control plane records it. The states are facts about the dispatch, not
// about the run: a run's lifecycle is answered by its backend, an attempt's
// dispatch state by the store that recorded the dispatch intent.
const (
	// AttemptDispatching marks a stored dispatch intent whose outcome is not
	// yet established: the remote call is in flight, or the worker that made
	// it died without recording one.
	AttemptDispatching = "dispatching"
	// AttemptStarted marks a dispatch the backend acknowledged — a start
	// receipt came back, or the backend located the run when reconciled.
	AttemptStarted = "started"
	// AttemptUnknown marks a dispatch whose receipt was lost and whose
	// outcome no probe could establish. It is an explicit state, never a
	// silent second dispatch: the run waits for reconciliation.
	AttemptUnknown = "unknown"
	// AttemptFailed marks a dispatch the backend definitively refused before
	// any execution existed (a rejected start). Only this state allows the
	// same attempt identity to be claimed and dispatched again.
	AttemptFailed = "failed"
)

// RunAttempt is one actual dispatch of a run: the durable record written
// before the remote call is made, updated with its receipt, and kept as
// history afterwards. A logical run may have several attempts; each attempt
// belongs to exactly one backend, and retries of the same logical dispatch —
// worker crashes, replays, lost responses — converge on the same attempt
// identity instead of silently starting another remote execution.
type RunAttempt struct {
	AttemptID string `json:"attempt_id"`
	RunID     string `json:"run_id"`
	// AccountID and ProjectID are the attempt's tenant scope — the same pair
	// the run carries, recorded with the dispatch so the record is readable
	// and isolated on its own.
	AccountID string     `json:"account_id,omitempty"`
	ProjectID string     `json:"project_id,omitempty"`
	Backend   BackendRef `json:"backend"`
	// DispatchState is one of the Attempt* states above.
	DispatchState string `json:"dispatch_state"`
	// BackendTaskID is the backend's own identifier for the dispatched work,
	// when the backend provides one; empty when it does not.
	BackendTaskID string    `json:"backend_task_id,omitempty"`
	DispatchedAt  time.Time `json:"dispatched_at,omitzero"`
	ReceiptAt     time.Time `json:"receipt_at,omitzero"`
	UpdatedAt     time.Time `json:"updated_at,omitzero"`
}

// AttemptIDForRun derives the deterministic attempt identity for a run's
// n-th dispatch (n starting at 1): stable across replays of the same logical
// dispatch, distinct across deliberate re-dispatches. The derivation is the
// contract — a caller re-submitting the same run derives the same attempt id
// and therefore converges on the recorded attempt.
func AttemptIDForRun(runID string, attempt int) string {
	return runID + ":a" + strconv.Itoa(attempt)
}
