package agentosruntime

import (
	"context"
	"fmt"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
)

// PendingRunDispatch is one claimed dispatch intent: the spec travels with
// the row, so whoever claims it can finish the acceptance.
type PendingRunDispatch struct {
	RunID    string
	Spec     *agentos.RunSpec
	Attempts int
}

// RunDispatchOutbox is the durable dispatch intent of an accepted run. The
// architecture's acceptance transaction writes it; the dispatch that settles
// drops it; the relay re-drives whatever remains — a crash between
// acceptance and dispatch no longer strands an accepted run. Re-driving is
// idempotent by construction: the attempt protocol single-writes the
// dispatch and the cancel gate keeps an applied withdrawal respected.
type RunDispatchOutbox interface {
	// Enqueue records the acceptance's dispatch intent. Idempotent: a
	// replayed acceptance converges on the one row.
	Enqueue(ctx context.Context, spec *agentos.RunSpec) error
	// ClaimPending claims ready rows atomically (one claim per row until its
	// lease lapses) and returns their specs.
	ClaimPending(ctx context.Context, limit int, lease time.Duration) ([]PendingRunDispatch, error)
	// Complete drops the row whose dispatch settled. A row exists exactly
	// while its acceptance still owes a dispatch.
	Complete(ctx context.Context, runID string) error
	// Defer parks a failed redrive behind the supplied backoff, recording
	// the attempt count and the cause.
	Defer(ctx context.Context, runID, cause string, attempts int, backoff time.Duration) error
}

// MemoryRunDispatchOutbox is the in-process dispatch outbox: same claim
// discipline, no durability. It serves tests, examples, and embedders
// running without the full Postgres stack — deployments that need an
// acceptance to survive the process use the Postgres store.
type MemoryRunDispatchOutbox struct {
	mu      sync.Mutex
	pending map[string]*memoryDispatchRow
}

type memoryDispatchRow struct {
	spec        *agentos.RunSpec
	attempts    int
	lastError   string
	availableAt time.Time
}

// NewMemoryRunDispatchOutbox creates an empty in-process dispatch outbox.
func NewMemoryRunDispatchOutbox() *MemoryRunDispatchOutbox {
	return &MemoryRunDispatchOutbox{pending: make(map[string]*memoryDispatchRow)}
}

// Enqueue records the acceptance's dispatch intent, idempotently.
func (o *MemoryRunDispatchOutbox) Enqueue(_ context.Context, spec *agentos.RunSpec) error {
	if spec == nil || spec.RunID == "" {
		return fmt.Errorf("run dispatch outbox: %w", errDispatchSpecRequired)
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	if _, ok := o.pending[spec.RunID]; !ok {
		o.pending[spec.RunID] = &memoryDispatchRow{spec: spec, availableAt: time.Now()}
	}

	return nil
}

// ClaimPending claims ready rows: an in-lease row is not re-claimed until
// its lease lapses, so two relays never re-drive the same acceptance.
func (o *MemoryRunDispatchOutbox) ClaimPending(
	_ context.Context,
	limit int,
	lease time.Duration,
) ([]PendingRunDispatch, error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	now := time.Now()
	claimed := make([]PendingRunDispatch, 0)

	for runID, row := range o.pending {
		if len(claimed) >= limit {
			break
		}

		if row.availableAt.After(now) {
			continue
		}

		claimed = append(claimed, PendingRunDispatch{RunID: runID, Spec: row.spec, Attempts: row.attempts})

		row.availableAt = now.Add(lease)
	}

	return claimed, nil
}

// Complete drops the row whose dispatch settled.
func (o *MemoryRunDispatchOutbox) Complete(_ context.Context, runID string) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	delete(o.pending, runID)

	return nil
}

// Defer parks a failed redrive behind the supplied backoff.
func (o *MemoryRunDispatchOutbox) Defer(
	_ context.Context,
	runID, cause string,
	attempts int,
	backoff time.Duration,
) error {
	o.mu.Lock()
	defer o.mu.Unlock()

	if row, ok := o.pending[runID]; ok {
		row.attempts = attempts
		row.lastError = cause
		row.availableAt = time.Now().Add(backoff)
	}

	return nil
}

var errDispatchSpecRequired = fmt.Errorf("run spec is required")
