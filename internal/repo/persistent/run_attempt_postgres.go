package persistent

import (
	"context"
	"errors"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

// RunAttemptRepo is the Postgres-backed dispatch record: the authority for
// attempt claims and receipts. Statements and guarded transitions live in
// queries/run_attempt.sql; this file owns the claim protocol around them.
type RunAttemptRepo struct {
	*postgres.Postgres

	queries *sqlcgen.Queries
}

var (
	errRunAttemptSettlementRefused = errors.New("run attempt state refuses settlement")
	errRunAttemptRecordRequired    = errors.New("run attempt record is required")
)

// NewRunAttemptRepo creates a Postgres-backed run attempt store.
func NewRunAttemptRepo(pg *postgres.Postgres) *RunAttemptRepo {
	return &RunAttemptRepo{Postgres: pg, queries: sqlcgen.New(pg.Pool)}
}

// ClaimDispatch inserts the dispatch intent, or re-claims an attempt whose
// dispatch definitively failed. claimed=false hands back the existing record:
// the dispatch is claimed, started, or unresolved, and reconciling it is the
// caller's job — a second dispatch is never started from here.
func (r *RunAttemptRepo) ClaimDispatch(ctx context.Context, attempt *agentos.RunAttempt) (bool, *agentos.RunAttempt, error) {
	if attempt == nil || attempt.AttemptID == "" {
		return false, nil, fmt.Errorf("RunAttemptRepo - ClaimDispatch - %w", errRunAttemptRecordRequired)
	}

	inserted, err := r.queries.ClaimRunAttempt(ctx, sqlcgen.ClaimRunAttemptParams{
		AttemptID:   attempt.AttemptID,
		RunID:       attempt.RunID,
		AccountID:   attempt.AccountID,
		ProjectID:   attempt.ProjectID,
		BackendKind: string(attempt.Backend.Kind),
		BackendName: attempt.Backend.Name,
	})
	if err != nil {
		return false, nil, fmt.Errorf("RunAttemptRepo - ClaimDispatch - insert: %w", err)
	}

	if inserted > 0 {
		return true, nil, nil
	}

	existing, err := r.queries.GetRunAttempt(ctx, attempt.AttemptID)
	if err != nil {
		return false, nil, fmt.Errorf("RunAttemptRepo - ClaimDispatch - read existing: %w", err)
	}

	if existing.DispatchState != agentos.AttemptFailed {
		record := attemptFromRow(&existing)

		return false, &record, nil
	}

	reclaimed, err := r.queries.ReclaimFailedRunAttempt(ctx, attempt.AttemptID)
	if err != nil {
		return false, nil, fmt.Errorf("RunAttemptRepo - ClaimDispatch - reclaim: %w", err)
	}

	if reclaimed == 0 {
		// Another writer re-claimed the failed attempt between the read and
		// the update: that writer owns the dispatch now.
		record := attemptFromRow(&existing)

		return false, &record, nil
	}

	reclaimedAttempt, err := r.queries.GetRunAttempt(ctx, attempt.AttemptID)
	if err != nil {
		return false, nil, fmt.Errorf("RunAttemptRepo - ClaimDispatch - read reclaimed: %w", err)
	}

	record := attemptFromRow(&reclaimedAttempt)

	return true, &record, nil
}

// RecordReceipt settles an attempt as started with its backend task id.
func (r *RunAttemptRepo) RecordReceipt(ctx context.Context, attemptID, backendTaskID string) error {
	applied, err := r.queries.RecordRunAttemptReceipt(ctx, sqlcgen.RecordRunAttemptReceiptParams{
		AttemptID:     attemptID,
		BackendTaskID: backendTaskID,
	})

	return assertSettled("receipt", attemptID, applied, err)
}

// RecordFailed settles an attempt as definitively refused before execution.
func (r *RunAttemptRepo) RecordFailed(ctx context.Context, attemptID string) error {
	applied, err := r.queries.RecordRunAttemptFailed(ctx, attemptID)

	return assertSettled("failed", attemptID, applied, err)
}

// RecordUnknown settles an attempt as explicitly unresolved.
func (r *RunAttemptRepo) RecordUnknown(ctx context.Context, attemptID string) error {
	applied, err := r.queries.RecordRunAttemptUnknown(ctx, attemptID)

	return assertSettled("unknown", attemptID, applied, err)
}

// ListRunAttempts returns a run's attempts oldest-first.
func (r *RunAttemptRepo) ListRunAttempts(ctx context.Context, runID string) ([]agentos.RunAttempt, error) {
	rows, err := r.queries.ListRunAttempts(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("RunAttemptRepo - ListRunAttempts: %w", err)
	}

	return attemptsFromRows(rows), nil
}

// assertSettled turns a guarded transition into the two honest outcomes:
// applied, or refused — a refused settlement is an error, never a silent
// skip, because the caller's next decision depends on the recorded state.
func assertSettled(transition, attemptID string, applied int64, err error) error {
	if err != nil {
		return fmt.Errorf("RunAttemptRepo - settle %s on %s: %w", transition, attemptID, err)
	}

	if applied == 0 {
		return fmt.Errorf("RunAttemptRepo - settle %s on %s: %w", transition, attemptID, errRunAttemptSettlementRefused)
	}

	return nil
}

func attemptFromRow(row *sqlcgen.GetRunAttemptRow) agentos.RunAttempt {
	return agentos.RunAttempt{
		AttemptID:     row.AttemptID,
		RunID:         row.RunID,
		Backend:       agentos.BackendRef{Kind: agentos.BackendKind(row.BackendKind), Name: row.BackendName},
		DispatchState: row.DispatchState,
		BackendTaskID: row.BackendTaskID,
		DispatchedAt:  row.DispatchedAt,
		ReceiptAt:     row.ReceiptAt.Time,
		UpdatedAt:     row.UpdatedAt,
	}
}

func attemptsFromRows(rows []sqlcgen.ListRunAttemptsRow) []agentos.RunAttempt {
	attempts := make([]agentos.RunAttempt, 0, len(rows))
	for i := range rows {
		attempts = append(attempts, agentos.RunAttempt{
			AttemptID:     rows[i].AttemptID,
			RunID:         rows[i].RunID,
			Backend:       agentos.BackendRef{Kind: agentos.BackendKind(rows[i].BackendKind), Name: rows[i].BackendName},
			DispatchState: rows[i].DispatchState,
			BackendTaskID: rows[i].BackendTaskID,
			DispatchedAt:  rows[i].DispatchedAt,
			ReceiptAt:     rows[i].ReceiptAt.Time,
			UpdatedAt:     rows[i].UpdatedAt,
		})
	}

	return attempts
}

// Compile-time proof the repo satisfies the runtime's attempt store.
var _ agentosruntime.RunAttemptStore = (*RunAttemptRepo)(nil)
