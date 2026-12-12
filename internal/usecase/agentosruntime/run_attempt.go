package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
)

var (
	errRunAttemptIDRequired = fmt.Errorf("run attempt store: attempt id is required")
	errRunAttemptNotFound   = fmt.Errorf("run attempt store: attempt not found")
)

// errRunAttemptTransition wraps the refusal a guarded settlement reports.
var errRunAttemptTransition = errors.New("run attempt store: dispatch state refuses settlement")

// RunAttemptStore is the durable dispatch record: the authority for attempt
// claims, receipts, and dispatch outcomes, per the fact-ownership table —
// attempt claims and remote-id correlation belong to the database, and only
// the dispatching coordinator requests their transitions.
//
// Every transition is guarded by the current dispatch state: a receipt
// settles only a dispatching or unknown attempt, a failure settles only a
// dispatching one, and only a failed attempt may be claimed again. A store
// that cannot apply a transition refuses it, so a late or duplicated writer
// cannot resurrect or overwrite a settled attempt.
type RunAttemptStore interface {
	// ClaimDispatch atomically claims the dispatch: it inserts the attempt
	// record, or re-claims an existing attempt whose dispatch definitively
	// failed (so the same identity is re-dispatched, not duplicated).
	// claimed=false returns the existing record — the dispatch is already
	// claimed, started, or unresolved, and the caller must reconcile, never
	// re-dispatch blindly.
	ClaimDispatch(ctx context.Context, attempt *agentos.RunAttempt) (claimed bool, existing *agentos.RunAttempt, err error)
	// RecordReceipt settles an attempt as started, recording the backend's
	// own task identifier when one is known. Valid from dispatching or
	// unknown: a located run is a located run, whichever path found it.
	RecordReceipt(ctx context.Context, attemptID, backendTaskID string) error
	// RecordFailed settles an attempt as definitively refused before any
	// execution existed. Valid only from dispatching.
	RecordFailed(ctx context.Context, attemptID string) error
	// RecordUnknown settles an attempt as unresolved: the dispatch may have
	// reached the backend and nothing established otherwise. Valid only from
	// dispatching.
	RecordUnknown(ctx context.Context, attemptID string) error
	// ListRunAttempts returns a run's attempts oldest-first.
	ListRunAttempts(ctx context.Context, runID string) ([]agentos.RunAttempt, error)
}

// MemoryRunAttemptStore is the in-process RunAttemptStore: same guarded
// transitions, no durability. It serves tests, examples, and embedders
// running without the full Postgres stack — a deployment that needs the
// dispatch record to survive restarts uses the Postgres store.
type MemoryRunAttemptStore struct {
	mu       sync.Mutex
	attempts map[string]agentos.RunAttempt
}

// NewMemoryRunAttemptStore creates an empty in-process attempt store.
func NewMemoryRunAttemptStore() *MemoryRunAttemptStore {
	return &MemoryRunAttemptStore{attempts: make(map[string]agentos.RunAttempt)}
}

// ClaimDispatch inserts the attempt, or re-claims a failed one. An attempt
// claimed by this call carries the caller's dispatch time; a re-claimed one
// keeps its identity and history and moves back to dispatching.
func (s *MemoryRunAttemptStore) ClaimDispatch(_ context.Context, attempt *agentos.RunAttempt) (bool, *agentos.RunAttempt, error) {
	if attempt == nil || attempt.AttemptID == "" {
		return false, nil, errRunAttemptIDRequired
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.attempts[attempt.AttemptID]
	if !ok {
		stored := *attempt
		stored.DispatchState = agentos.AttemptDispatching

		if stored.DispatchedAt.IsZero() {
			stored.DispatchedAt = time.Now()
		}

		stored.UpdatedAt = stored.DispatchedAt
		s.attempts[stored.AttemptID] = stored

		return true, nil, nil
	}

	if existing.DispatchState != agentos.AttemptFailed {
		return false, &existing, nil
	}

	existing.DispatchState = agentos.AttemptDispatching
	existing.Backend = attempt.Backend
	existing.ReceiptAt = time.Time{}
	existing.UpdatedAt = time.Now()
	s.attempts[existing.AttemptID] = existing

	return true, &existing, nil
}

// RecordReceipt settles a dispatching or unknown attempt as started. A
// receipt for an already-started attempt is the same fact twice and settles
// idempotently — the first task id and receipt time stand.
func (s *MemoryRunAttemptStore) RecordReceipt(_ context.Context, attemptID, backendTaskID string) error {
	return s.settle(attemptID, agentos.AttemptStarted, backendTaskID,
		agentos.AttemptDispatching, agentos.AttemptUnknown, agentos.AttemptStarted)
}

// RecordFailed settles a dispatching or probe-resolved attempt as refused
// before execution. A duplicate failure settles idempotently.
func (s *MemoryRunAttemptStore) RecordFailed(_ context.Context, attemptID string) error {
	return s.settle(attemptID, agentos.AttemptFailed, "",
		agentos.AttemptDispatching, agentos.AttemptUnknown, agentos.AttemptFailed)
}

// RecordUnknown settles a dispatching attempt as unresolved. A duplicate
// unknown settles idempotently.
func (s *MemoryRunAttemptStore) RecordUnknown(_ context.Context, attemptID string) error {
	return s.settle(attemptID, agentos.AttemptUnknown, "",
		agentos.AttemptDispatching, agentos.AttemptUnknown)
}

// ListRunAttempts returns the run's attempts oldest-first.
func (s *MemoryRunAttemptStore) ListRunAttempts(_ context.Context, runID string) ([]agentos.RunAttempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	attempts := make([]agentos.RunAttempt, 0)

	for i := range s.attempts {
		if s.attempts[i].RunID == runID {
			attempts = append(attempts, s.attempts[i])
		}
	}

	// Attempt ids derive from the run id and a counter, so lexical order is
	// dispatch order.
	sortAttemptsOldestFirst(attempts)

	return attempts, nil
}

func (s *MemoryRunAttemptStore) settle(attemptID, state, backendTaskID string, from ...string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.attempts[attemptID]
	if !ok {
		return fmt.Errorf("%w: %s", errRunAttemptNotFound, attemptID)
	}

	if slices.Contains(from, existing.DispatchState) {
		existing.DispatchState = state

		if backendTaskID != "" {
			existing.BackendTaskID = backendTaskID
		}

		if state == agentos.AttemptStarted && existing.ReceiptAt.IsZero() {
			existing.ReceiptAt = time.Now()
		}

		existing.UpdatedAt = time.Now()
		s.attempts[attemptID] = existing

		return nil
	}

	return fmt.Errorf("%w: %s in state %q cannot become %q", errRunAttemptTransition, attemptID, existing.DispatchState, state)
}

func sortAttemptsOldestFirst(attempts []agentos.RunAttempt) {
	for i := 1; i < len(attempts); i++ {
		for j := i; j > 0 && attempts[j].AttemptID < attempts[j-1].AttemptID; j-- {
			attempts[j], attempts[j-1] = attempts[j-1], attempts[j]
		}
	}
}
