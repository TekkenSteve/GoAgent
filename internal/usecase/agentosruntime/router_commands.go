package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/google/uuid"
)

// Signal sends a business signal to the backend that owns the run.
func (r *Router) Signal(ctx context.Context, ref agentos.RunRef, signal *agentoscore.Signal) error {
	if signal == nil {
		return fmt.Errorf("%w: signal is required", agentoscore.ErrInvalidSignal)
	}

	backend, err := r.backendForRun(ctx, ref)
	if err != nil {
		return err
	}

	if !SignalSupported(backend, signal) {
		return fmt.Errorf("%w: the backend owning run %q does not accept signals", agentoscore.ErrUnsupportedByBackend, ref.RunID)
	}

	prepared := cloneSignal(signal)

	return backend.Signal(ctx, ref.RunID, &prepared)
}

// Control sends a lifecycle operation to the backend that owns the run.
// Control records one durable control intent and hands it to the run's
// owner. The returned command is the operation the caller can ask about
// afterwards: acceptance is a fact before anything is handed over, and each
// later phase is recorded only as it is proven. A re-submitted keyed intent
// converges on its command — delivered or settled commands are returned
// as-is, never re-signaled; an accepted-but-undelivered one (a crash between
// acceptance and delivery) is delivered now.
func (r *Router) Control(
	ctx context.Context,
	ref agentos.RunRef,
	control *agentoscore.ControlRequest,
) (*agentos.RunCommand, error) {
	if err := agentoscore.ValidateControlRequest(control); err != nil {
		return nil, err
	}

	backend, err := r.backendForRun(ctx, ref)
	if err != nil {
		return nil, err
	}

	command, created, existing, err := r.acceptControl(ctx, ref, control)
	if err != nil {
		return nil, err
	}

	if !created {
		return r.reconcileCommand(ctx, backend, ref, control, existing)
	}

	return r.deliverCommand(ctx, backend, ref, control, command.CommandID)
}

// acceptControl writes the intent — or finds the command a prior accept
// already recorded for the same key. Unkeyed requests are distinct intents
// and get a fresh identity each.
func (r *Router) acceptControl(
	ctx context.Context,
	ref agentos.RunRef,
	control *agentoscore.ControlRequest,
) (command *agentos.RunCommand, created bool, existing *agentos.RunCommand, err error) {
	commandID := uuid.NewString()

	if control.IdempotencyKey != "" {
		commandID = agentos.CommandIDForRun(ref.RunID, control.IdempotencyKey)
	}

	created, existing, err = r.commands.Accept(ctx, &agentos.RunCommand{
		CommandID:      commandID,
		RunID:          ref.RunID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		Operation:      control.Operation,
		IdempotencyKey: control.IdempotencyKey,
		ActorID:        control.ActorID,
		RequestedAt:    control.RequestedAt,
	})
	if err != nil {
		return nil, false, nil, err
	}

	if created {
		return &agentos.RunCommand{
			CommandID:      commandID,
			RunID:          ref.RunID,
			AccountID:      ref.AccountID,
			ProjectID:      ref.ProjectID,
			Operation:      control.Operation,
			IdempotencyKey: control.IdempotencyKey,
			ActorID:        control.ActorID,
			RequestedAt:    control.RequestedAt,
			State:          agentos.CommandAccepted,
		}, true, nil, nil
	}

	return nil, false, existing, nil
}

// reconcileCommand answers a re-submitted keyed intent by its recorded
// state: delivered or settled commands stand as-is, and an accepted one —
// accepted but never handed over — is delivered now.
func (r *Router) reconcileCommand(
	ctx context.Context,
	backend AgentBackend,
	ref agentos.RunRef,
	control *agentoscore.ControlRequest,
	existing *agentos.RunCommand,
) (*agentos.RunCommand, error) {
	if existing.State == agentos.CommandAccepted {
		return r.deliverCommand(ctx, backend, ref, control, existing.CommandID)
	}

	return existing, nil
}

// deliverCommand hands the intent to the run's owner and records what the
// handoff provably produced: delivered, a capability refusal, or a failure.
func (r *Router) deliverCommand(
	ctx context.Context,
	backend AgentBackend,
	ref agentos.RunRef,
	control *agentoscore.ControlRequest,
	commandID string,
) (*agentos.RunCommand, error) {
	if !ControlSupported(backend, control.Operation) {
		reason := fmt.Sprintf("the backend owning run %q does not accept %s", ref.RunID, control.Operation)

		if err := r.commands.MarkUnsupported(ctx, commandID, reason); err != nil {
			return nil, err
		}

		return nil, fmt.Errorf("%w: %s", agentoscore.ErrUnsupportedByBackend, reason)
	}

	prepared := cloneControlRequest(control)

	if err := backend.Control(ctx, ref.RunID, &prepared); err != nil {
		if markErr := r.commands.MarkFailed(ctx, commandID, err.Error()); markErr != nil {
			return nil, errors.Join(err, markErr)
		}

		return nil, err
	}

	if err := r.commands.MarkDelivered(ctx, commandID); err != nil {
		return nil, err
	}

	return r.commands.GetRunCommand(ctx, commandID)
}

// GetRunCommands returns a run's control commands oldest-first: the durable
// record of every stated intent and what each provably produced.
func (r *Router) GetRunCommands(ctx context.Context, ref agentos.RunRef) ([]agentos.RunCommand, error) {
	if _, err := r.backendForRun(ctx, ref); err != nil {
		return nil, err
	}

	return r.commands.ListRunCommands(ctx, ref.RunID)
}

// Status queries the backend that owns the run.
func (r *Router) Status(ctx context.Context, ref agentos.RunRef) (agentos.RunStatus, error) {
	backend, err := r.backendForRun(ctx, ref)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	status, err := backend.Status(ctx, ref.RunID)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	normalized, err := normalizeOwnedRunStatus(ref.RunID, &status)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if err := r.settleObservableCommands(ctx, ref.RunID, normalized.LifecycleState); err != nil {
		return agentos.RunStatus{}, err
	}

	return normalized, nil
}

// settleObservableCommands settles delivered commands whose effect the
// backend's observable state shows: a delivered cancel whose run reads
// canceled, a delivered pause whose run reads paused. A settlement that
// cannot be recorded fails the read so the next one retries it — the same
// contract the status milestones follow. Resume's effect is not
// independently observable (a running run proves nothing about which resume
// it answered), so delivered resumes stay delivered: that is the honest
// state, not a missing one.
func (r *Router) settleObservableCommands(ctx context.Context, runID, lifecycle string) error {
	delivered, err := r.commands.ListRunCommandsInState(ctx, runID, agentos.CommandDelivered)
	if err != nil {
		return err
	}

	for i := range delivered {
		if !commandEffectObserved(delivered[i].Operation, lifecycle) {
			continue
		}

		if err := r.commands.MarkEffectObserved(ctx, delivered[i].CommandID); err != nil {
			return err
		}
	}

	return nil
}

func commandEffectObserved(operation agentoscore.ControlOperation, lifecycle string) bool {
	switch operation {
	case agentoscore.ControlCancel:
		return lifecycle == lifecycleCanceled
	case agentoscore.ControlPause:
		return lifecycle == lifecyclePaused
	case agentoscore.ControlResume:
		// A running run proves nothing about which resume it answered: the
		// effect is real but not attributable, so it is not observed.
		return false
	default:
		return false
	}
}

// Subscribe opens a stream subscription through the backend selected by the scope.
func (r *Router) Subscribe(ctx context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	ref, err := r.refForScope(ctx, scope)
	if err != nil {
		return nil, err
	}

	backend, err := r.registry.Get(ref)
	if err != nil {
		return nil, err
	}

	return backend.Subscribe(ctx, scope)
}

// backendForRun resolves the backend that owns a run, enforcing the caller's
// tenant first.
//
// This is the single chokepoint for operations addressed by run id: a caller
// that names an account can only reach runs that account owns, and "not found"
// and "not yours" are answered identically because whether another account's
// run exists is not the caller's business. Callers with no request-derived
// identity (in-process components that already resolved ownership) leave the
// account empty and pass through.
func (r *Router) backendForRun(ctx context.Context, ref agentos.RunRef) (AgentBackend, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}

	if strings.TrimSpace(ref.AccountID) != "" {
		ownership, found, err := r.index.GetRunBackend(ctx, ref.RunID)
		if err != nil {
			return nil, err
		}

		if !found || !ref.Matches(&ownership) {
			return nil, fmt.Errorf("%w: %s", agentoscore.ErrRunRouteNotFound, ref.RunID)
		}
	}

	backendRef, err := r.index.Resolve(ctx, ref.RunID)
	if err != nil {
		return nil, err
	}

	return r.registry.Get(backendRef)
}

func (r *Router) refForScope(ctx context.Context, scope agentoscore.StreamScope) (agentos.BackendRef, error) {
	if scope.RunID == "" {
		return agentos.BackendRef{}, fmt.Errorf("%w: run id is required for backend routing", agentoscore.ErrInvalidStreamScope)
	}

	return r.index.Resolve(ctx, scope.RunID)
}

func cloneRunSpec(spec *agentos.RunSpec) agentos.RunSpec {
	clone := *spec
	clone.Metadata = cloneStringMap(spec.Metadata)
	clone.Input = cloneAnyMap(spec.Input)

	if spec.Environment != nil {
		environment := *spec.Environment
		clone.Environment = &environment
	}

	return clone
}

func cloneSignal(signal *agentoscore.Signal) agentoscore.Signal {
	clone := *signal
	clone.Payload = cloneAnyMap(signal.Payload)

	return clone
}

func cloneControlRequest(control *agentoscore.ControlRequest) agentoscore.ControlRequest {
	clone := *control
	clone.Metadata = cloneStringMap(control.Metadata)

	return clone
}

func cloneStringMap(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}

	clone := make(map[string]string, len(input))
	maps.Copy(clone, input)

	return clone
}

func cloneAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}

	clone := make(map[string]any, len(input))
	maps.Copy(clone, input)

	return clone
}
