package persistent

import (
	"context"
	"errors"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

// RunCommandRepo is the Postgres-backed control-intent record: the authority
// for command acceptance and settlement. Statements and guarded transitions
// live in queries/run_command.sql; this file owns the accept protocol around
// them.
type RunCommandRepo struct {
	*postgres.Postgres

	queries *sqlcgen.Queries
}

var (
	errRunCommandRecordRequired    = errors.New("run command record is required")
	errRunCommandSettlementRefused = errors.New("run command state refuses settlement")
)

// NewRunCommandRepo creates a Postgres-backed run command store.
func NewRunCommandRepo(pg *postgres.Postgres) *RunCommandRepo {
	return &RunCommandRepo{Postgres: pg, queries: sqlcgen.New(pg.Pool)}
}

// Accept inserts the durable intent. created=false hands back the command a
// prior accept recorded for the same (run, idempotency key) — reconciling it
// is the caller's job; a second command is never issued from here.
func (r *RunCommandRepo) Accept(ctx context.Context, command *agentos.RunCommand) (bool, *agentos.RunCommand, error) {
	if command == nil || command.CommandID == "" {
		return false, nil, fmt.Errorf("RunCommandRepo - Accept - %w", errRunCommandRecordRequired)
	}

	inserted, err := r.queries.AcceptRunCommand(ctx, sqlcgen.AcceptRunCommandParams{
		CommandID:      command.CommandID,
		RunID:          command.RunID,
		AccountID:      command.AccountID,
		ProjectID:      command.ProjectID,
		Operation:      string(command.Operation),
		IdempotencyKey: command.IdempotencyKey,
		ActorID:        command.ActorID,
	})
	if err != nil {
		return false, nil, fmt.Errorf("RunCommandRepo - Accept - insert: %w", err)
	}

	if inserted > 0 {
		return true, nil, nil
	}

	existing, err := r.queries.GetRunCommand(ctx, command.CommandID)
	if err != nil {
		return false, nil, fmt.Errorf("RunCommandRepo - Accept - read existing: %w", err)
	}

	record := runCommandFromRow(&existing)

	return false, &record, nil
}

// GetRunCommand loads one command by its id.
func (r *RunCommandRepo) GetRunCommand(ctx context.Context, commandID string) (*agentos.RunCommand, error) {
	row, err := r.queries.GetRunCommand(ctx, commandID)
	if err != nil {
		return nil, fmt.Errorf("RunCommandRepo - GetRunCommand: %w", err)
	}

	record := runCommandFromRow(&row)

	return &record, nil
}

// MarkDelivered moves an accepted command to delivered.
func (r *RunCommandRepo) MarkDelivered(ctx context.Context, commandID string) error {
	applied, err := r.queries.MarkRunCommandDelivered(ctx, commandID)

	return assertCommandSettled("delivered", commandID, applied, err)
}

// MarkUnsupported records a capability refusal.
func (r *RunCommandRepo) MarkUnsupported(ctx context.Context, commandID, reason string) error {
	applied, err := r.queries.MarkRunCommandUnsupported(ctx, sqlcgen.MarkRunCommandUnsupportedParams{
		CommandID: commandID,
		Reason:    reason,
	})

	return assertCommandSettled("unsupported", commandID, applied, err)
}

// MarkFailed records a failed handoff.
func (r *RunCommandRepo) MarkFailed(ctx context.Context, commandID, reason string) error {
	applied, err := r.queries.MarkRunCommandFailed(ctx, sqlcgen.MarkRunCommandFailedParams{
		CommandID: commandID,
		Reason:    reason,
	})

	return assertCommandSettled("failed", commandID, applied, err)
}

// MarkEffectObserved settles a delivered command with its observed effect.
func (r *RunCommandRepo) MarkEffectObserved(ctx context.Context, commandID string) error {
	applied, err := r.queries.MarkRunCommandEffectObserved(ctx, commandID)

	return assertCommandSettled("effect_observed", commandID, applied, err)
}

// ListRunCommands returns a run's commands oldest-first.
func (r *RunCommandRepo) ListRunCommands(ctx context.Context, runID string) ([]agentos.RunCommand, error) {
	rows, err := r.queries.ListRunCommands(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("RunCommandRepo - ListRunCommands: %w", err)
	}

	return runCommandsFromRows(rows), nil
}

// ListRunCommandsInState returns a run's commands in one state.
func (r *RunCommandRepo) ListRunCommandsInState(ctx context.Context, runID, state string) ([]agentos.RunCommand, error) {
	rows, err := r.queries.ListRunCommandsInState(ctx, sqlcgen.ListRunCommandsInStateParams{
		RunID: runID,
		State: state,
	})
	if err != nil {
		return nil, fmt.Errorf("RunCommandRepo - ListRunCommandsInState: %w", err)
	}

	return runCommandsFromStateRows(rows), nil
}

// assertCommandSettled turns a guarded transition into the two honest
// outcomes: applied, or refused — a refused settlement is an error, never a
// silent skip, because the caller's next decision depends on the recorded
// state.
func assertCommandSettled(transition, commandID string, applied int64, err error) error {
	if err != nil {
		return fmt.Errorf("RunCommandRepo - settle %s on %s: %w", transition, commandID, err)
	}

	if applied == 0 {
		return fmt.Errorf("RunCommandRepo - settle %s on %s: %w", transition, commandID, errRunCommandSettlementRefused)
	}

	return nil
}

func runCommandFromRow(row *sqlcgen.GetRunCommandRow) agentos.RunCommand {
	return agentos.RunCommand{
		CommandID:      row.CommandID,
		RunID:          row.RunID,
		Operation:      agentoscore.ControlOperation(row.Operation),
		State:          row.State,
		IdempotencyKey: row.IdempotencyKey,
		Reason:         row.Reason,
		ActorID:        row.ActorID,
		RequestedAt:    row.RequestedAt,
		DeliveredAt:    row.DeliveredAt.Time,
		SettledAt:      row.SettledAt.Time,
		UpdatedAt:      row.UpdatedAt,
	}
}

func runCommandsFromRows(rows []sqlcgen.ListRunCommandsRow) []agentos.RunCommand {
	commands := make([]agentos.RunCommand, 0, len(rows))
	for i := range rows {
		commands = append(commands, runCommandFromListRow(&rows[i]))
	}

	return commands
}

func runCommandsFromStateRows(rows []sqlcgen.ListRunCommandsInStateRow) []agentos.RunCommand {
	commands := make([]agentos.RunCommand, 0, len(rows))
	for i := range rows {
		commands = append(commands, agentos.RunCommand{
			CommandID:      rows[i].CommandID,
			RunID:          rows[i].RunID,
			Operation:      agentoscore.ControlOperation(rows[i].Operation),
			State:          rows[i].State,
			IdempotencyKey: rows[i].IdempotencyKey,
			Reason:         rows[i].Reason,
			ActorID:        rows[i].ActorID,
			RequestedAt:    rows[i].RequestedAt,
			DeliveredAt:    rows[i].DeliveredAt.Time,
			SettledAt:      rows[i].SettledAt.Time,
			UpdatedAt:      rows[i].UpdatedAt,
		})
	}

	return commands
}

func runCommandFromListRow(row *sqlcgen.ListRunCommandsRow) agentos.RunCommand {
	return agentos.RunCommand{
		CommandID:      row.CommandID,
		RunID:          row.RunID,
		Operation:      agentoscore.ControlOperation(row.Operation),
		State:          row.State,
		IdempotencyKey: row.IdempotencyKey,
		Reason:         row.Reason,
		ActorID:        row.ActorID,
		RequestedAt:    row.RequestedAt,
		DeliveredAt:    row.DeliveredAt.Time,
		SettledAt:      row.SettledAt.Time,
		UpdatedAt:      row.UpdatedAt,
	}
}

// Compile-time proof the repo satisfies the runtime's command store.
var _ agentosruntime.RunCommandStore = (*RunCommandRepo)(nil)
