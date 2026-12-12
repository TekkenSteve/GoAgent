package agentosruntime

import (
	"context"
	"fmt"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
)

var (
	errRunCommandIDRequired = fmt.Errorf("run command store: command id is required")
	errRunCommandNotFound   = fmt.Errorf("run command store: command not found")
)

// errRunCommandTransition wraps the refusal a guarded command settlement
// reports.
var errRunCommandTransition = fmt.Errorf("run command store: command state refuses settlement")

// RunCommandStore is the durable control-intent record: acceptance,
// delivery, and the outcomes observation can prove, per the fact-ownership
// table — command acceptance belongs to the database, and the effect belongs
// to the backend's observable state, never to the delivery path's optimism.
//
// Every transition is guarded by the current state: only an accepted command
// may be delivered, refused, or failed; only a delivered command may have its
// effect observed. A store that cannot apply a transition refuses it, so a
// late or duplicated writer cannot rewrite a command's history.
type RunCommandStore interface {
	// Accept inserts the durable intent and reports created=true. A command
	// already recorded for the same (run, idempotency key) is returned with
	// created=false — the caller reconciles it; it never issues a second
	// command for one stated intent.
	Accept(ctx context.Context, command *agentos.RunCommand) (created bool, existing *agentos.RunCommand, err error)
	// MarkDelivered records the backend's acceptance of the handoff.
	MarkDelivered(ctx context.Context, commandID string) error
	// MarkUnsupported records a capability refusal: nothing was handed over.
	MarkUnsupported(ctx context.Context, commandID, reason string) error
	// MarkFailed records a handoff that failed before acceptance.
	MarkFailed(ctx context.Context, commandID, reason string) error
	// MarkEffectObserved settles a delivered command whose effect the
	// backend's observable state shows.
	MarkEffectObserved(ctx context.Context, commandID string) error
	// GetRunCommand loads one command by its id.
	GetRunCommand(ctx context.Context, commandID string) (*agentos.RunCommand, error)
	// ListRunCommands returns a run's commands oldest-first.
	ListRunCommands(ctx context.Context, runID string) ([]agentos.RunCommand, error)
	// ListRunCommandsInState returns a run's commands in one state, for the
	// observation path that settles them.
	ListRunCommandsInState(ctx context.Context, runID, state string) ([]agentos.RunCommand, error)
}

// MemoryRunCommandStore is the in-process RunCommandStore: same guarded
// transitions, no durability. It serves tests, examples, and embedders
// running without the full Postgres stack — a deployment that needs the
// command record to survive restarts uses the Postgres store.
type MemoryRunCommandStore struct {
	mu       sync.Mutex
	commands map[string]agentos.RunCommand
}

// NewMemoryRunCommandStore creates an empty in-process command store.
func NewMemoryRunCommandStore() *MemoryRunCommandStore {
	return &MemoryRunCommandStore{commands: make(map[string]agentos.RunCommand)}
}

// Accept inserts the intent, or returns the command a prior accept recorded
// for the same (run, idempotency key).
func (s *MemoryRunCommandStore) Accept(_ context.Context, command *agentos.RunCommand) (bool, *agentos.RunCommand, error) {
	if command == nil || command.CommandID == "" {
		return false, nil, errRunCommandIDRequired
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.commands[command.CommandID]
	if !ok {
		stored := *command
		stored.State = agentos.CommandAccepted

		if stored.RequestedAt.IsZero() {
			stored.RequestedAt = time.Now()
		}

		stored.UpdatedAt = stored.RequestedAt
		s.commands[stored.CommandID] = stored

		return true, nil, nil
	}

	return false, &existing, nil
}

// GetRunCommand loads one command by its id.
func (s *MemoryRunCommandStore) GetRunCommand(_ context.Context, commandID string) (*agentos.RunCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.commands[commandID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", errRunCommandNotFound, commandID)
	}

	return &existing, nil
}

// MarkDelivered moves an accepted command to delivered.
func (s *MemoryRunCommandStore) MarkDelivered(_ context.Context, commandID string) error {
	return s.settle(commandID, agentos.CommandDelivered, "", agentos.CommandAccepted)
}

// MarkUnsupported records a capability refusal.
func (s *MemoryRunCommandStore) MarkUnsupported(_ context.Context, commandID, reason string) error {
	return s.settle(commandID, agentos.CommandUnsupported, reason, agentos.CommandAccepted)
}

// MarkFailed records a failed handoff.
func (s *MemoryRunCommandStore) MarkFailed(_ context.Context, commandID, reason string) error {
	return s.settle(commandID, agentos.CommandFailed, reason, agentos.CommandAccepted)
}

// MarkEffectObserved settles a delivered command with its observed effect.
func (s *MemoryRunCommandStore) MarkEffectObserved(_ context.Context, commandID string) error {
	return s.settle(commandID, agentos.CommandEffectObserved, "", agentos.CommandDelivered)
}

// ListRunCommands returns the run's commands oldest-first.
func (s *MemoryRunCommandStore) ListRunCommands(_ context.Context, runID string) ([]agentos.RunCommand, error) {
	return s.listWhere(runID, "")
}

// ListRunCommandsInState returns the run's commands in one state.
func (s *MemoryRunCommandStore) ListRunCommandsInState(_ context.Context, runID, state string) ([]agentos.RunCommand, error) {
	return s.listWhere(runID, state)
}

func (s *MemoryRunCommandStore) listWhere(runID, state string) ([]agentos.RunCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	commands := make([]agentos.RunCommand, 0)

	for i := range s.commands {
		stored := s.commands[i]
		if stored.RunID != runID {
			continue
		}

		if state != "" && stored.State != state {
			continue
		}

		commands = append(commands, stored)
	}

	// Command ids derive from the run id (and key or a fresh unique id), so
	// request order is a stable sort key here and in the SQL store.
	sortCommandsOldestFirst(commands)

	return commands, nil
}

func (s *MemoryRunCommandStore) settle(commandID, state, reason, from string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.commands[commandID]
	if !ok {
		return fmt.Errorf("%w: %s", errRunCommandNotFound, commandID)
	}

	if existing.State != from {
		return fmt.Errorf("%w: %s in state %q cannot become %q", errRunCommandTransition, commandID, existing.State, state)
	}

	existing.State = state
	existing.Reason = reason

	now := time.Now()

	switch state {
	case agentos.CommandDelivered:
		existing.DeliveredAt = now
	case agentos.CommandEffectObserved:
		existing.SettledAt = now
	case agentos.CommandUnsupported, agentos.CommandFailed:
		existing.SettledAt = now
	}

	existing.UpdatedAt = now
	s.commands[commandID] = existing

	return nil
}

func sortCommandsOldestFirst(commands []agentos.RunCommand) {
	for i := 1; i < len(commands); i++ {
		for j := i; j > 0 && commands[j].RequestedAt.Before(commands[j-1].RequestedAt); j-- {
			commands[j], commands[j-1] = commands[j-1], commands[j]
		}
	}
}
