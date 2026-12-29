package persistent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

// The dispatch outbox is the durable half of run acceptance: a row exists
// exactly while an accepted run still owes a dispatch. The spec travels with
// the row so the relay can finish an acceptance the original process could
// not — re-driving is not the caller's job.

var errDispatchSpecRequired = errors.New("run dispatch outbox: run spec is required")

// poisonDispatchBackoff parks an unreadable-spec row long enough that a
// human looking at last_error finds it before the relay spins on it again.
const poisonDispatchBackoff = time.Hour

// RunDispatchOutboxRepo is the Postgres-backed dispatch outbox. Claiming
// follows the run event outbox's discipline (SKIP LOCKED + lease); the
// statements live in queries/run_dispatch_outbox.sql.
type RunDispatchOutboxRepo struct {
	*postgres.Postgres

	queries *sqlcgen.Queries
}

// NewRunDispatchOutboxRepo creates a Postgres-backed run dispatch outbox.
func NewRunDispatchOutboxRepo(pg *postgres.Postgres) *RunDispatchOutboxRepo {
	return &RunDispatchOutboxRepo{Postgres: pg, queries: sqlcgen.New(pg.Pool)}
}

// Enqueue records the acceptance's dispatch intent; a replayed acceptance
// converges on the one row.
func (r *RunDispatchOutboxRepo) Enqueue(ctx context.Context, spec *agentos.RunSpec) error {
	if spec == nil || spec.RunID == "" {
		return fmt.Errorf("RunDispatchOutboxRepo - Enqueue - %w", errDispatchSpecRequired)
	}

	specJSON, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("RunDispatchOutboxRepo - Enqueue - marshal spec: %w", err)
	}

	if _, err := r.queries.EnqueueRunDispatch(ctx, sqlcgen.EnqueueRunDispatchParams{
		RunID:     spec.RunID,
		AccountID: spec.AccountID,
		ProjectID: spec.ProjectID,
		Spec:      specJSON,
	}); err != nil {
		return fmt.Errorf("RunDispatchOutboxRepo - Enqueue - insert: %w", err)
	}

	return nil
}

// ClaimPending claims ready rows for the relay and returns their specs.
func (r *RunDispatchOutboxRepo) ClaimPending(
	ctx context.Context,
	limit int,
	lease time.Duration,
) ([]agentosruntime.PendingRunDispatch, error) {
	rows, err := r.queries.ClaimRunDispatches(ctx, sqlcgen.ClaimRunDispatchesParams{
		BatchLimit:   clampInt32(limit),
		LeaseSeconds: lease.Seconds(),
	})
	if err != nil {
		return nil, fmt.Errorf("RunDispatchOutboxRepo - ClaimPending: %w", err)
	}

	pending := make([]agentosruntime.PendingRunDispatch, 0, len(rows))
	for i := range rows {
		spec, err := runSpecFromJSON(rows[i].Spec)
		if err != nil {
			// A spec the platform cannot read back is poison: park it with
			// the cause rather than dropping the acceptance silently.
			if deferErr := r.Defer(ctx, rows[i].RunID, err.Error(), int(rows[i].Attempts)+1, poisonDispatchBackoff); deferErr != nil {
				return nil, errors.Join(err, deferErr)
			}

			continue
		}

		pending = append(pending, agentosruntime.PendingRunDispatch{
			RunID:    rows[i].RunID,
			Spec:     spec,
			Attempts: int(rows[i].Attempts),
		})
	}

	return pending, nil
}

// Complete drops the row whose dispatch settled.
func (r *RunDispatchOutboxRepo) Complete(ctx context.Context, runID string) error {
	if _, err := r.queries.CompleteRunDispatch(ctx, runID); err != nil {
		return fmt.Errorf("RunDispatchOutboxRepo - Complete - %s: %w", runID, err)
	}

	return nil
}

// Defer parks a failed redrive behind the supplied backoff.
func (r *RunDispatchOutboxRepo) Defer(
	ctx context.Context,
	runID, cause string,
	attempts int,
	backoff time.Duration,
) error {
	if _, err := r.queries.DeferRunDispatch(ctx, sqlcgen.DeferRunDispatchParams{
		RunID:          runID,
		Attempts:       clampInt32(attempts),
		LastError:      cause,
		BackoffSeconds: backoff.Seconds(),
	}); err != nil {
		return fmt.Errorf("RunDispatchOutboxRepo - Defer - %s: %w", runID, err)
	}

	return nil
}

func runSpecFromJSON(raw []byte) (*agentos.RunSpec, error) {
	var spec agentos.RunSpec

	if err := json.Unmarshal(raw, &spec); err != nil {
		return nil, fmt.Errorf("run dispatch outbox - spec unreadable: %w", err)
	}

	if spec.RunID == "" {
		return nil, fmt.Errorf("run dispatch outbox - spec unreadable: %w", errDispatchSpecRequired)
	}

	return &spec, nil
}

// Compile-time proof the repo satisfies the runtime's dispatch outbox.
var _ agentosruntime.RunDispatchOutbox = (*RunDispatchOutboxRepo)(nil)
