package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/google/uuid"
)

// RunBackendIndex records which backend owns each run.
type RunBackendIndex interface {
	Bind(ctx context.Context, spec *agentos.RunSpec, status *agentos.RunStatus) error
	BindPlanNode(ctx context.Context, planID, nodeID string, spec *agentos.RunSpec, status *agentos.RunStatus) error
	GetRunBackend(ctx context.Context, runID string) (agentos.RunBackendOwnership, bool, error)
	Resolve(ctx context.Context, runID string) (agentos.BackendRef, error)
}

// BackendSelector resolves a backend for runs that do not specify one directly.
type BackendSelector interface {
	Select(ctx context.Context, spec *agentos.RunSpec) (agentos.BackendRef, error)
}

// attemptDispatchLease bounds how long a stored dispatch intent may still be
// in flight: the first dispatcher's remote call must finish (or die) inside
// it. A probe may re-arm a not-found attempt only once the lease has expired;
// before that, the negative proves nothing — the original call may not have
// left the building yet, and re-dispatching could duplicate it. The lease
// exceeds every backend Start path's deadline: external starts run inside
// Temporal activities capped at a minute, native starts are workflow starts.
const attemptDispatchLease = 2 * time.Minute

// The lifecycle readings whose meaning is settled enough to observe a
// command's effect on: a run reading canceled is what a delivered cancel
// asked for; a run reading paused is what a delivered pause asked for.
const (
	lifecycleCanceled = "canceled"
	lifecyclePaused   = "paused"
)

// Router directs AgentOS operations to the backend that owns the run.
type Router struct {
	registry        *Registry
	index           RunBackendIndex
	attempts        RunAttemptStore
	commands        RunCommandStore
	dispatches      RunDispatchOutbox
	backendSelector BackendSelector
}

// NewRouter creates a backend router. The attempt store is required: every
// dispatch this router performs is recorded before the remote call is made,
// so a lost receipt is reconciled instead of blindly re-dispatched. The
// command store is required the same way: every control intent is recorded
// before anything is handed to the run's owner, so the operation outlives
// the request that stated it. The dispatch outbox is the acceptance's
// durable half: an accepted run that never reached its dispatch is
// re-driven by the relay instead of stranded.
func NewRouter(
	registry *Registry,
	index RunBackendIndex,
	attempts RunAttemptStore,
	commands RunCommandStore,
	dispatches RunDispatchOutbox,
) (*Router, error) {
	if registry == nil {
		return nil, fmt.Errorf("%w: nil registry", agentoscore.ErrBackendNotFound)
	}

	if index == nil {
		return nil, fmt.Errorf("%w: nil run backend index", agentoscore.ErrRunRouteNotFound)
	}

	if attempts == nil {
		return nil, fmt.Errorf("%w: nil run attempt store", agentoscore.ErrInvalidRunSpec)
	}

	if commands == nil {
		return nil, fmt.Errorf("%w: nil run command store", agentoscore.ErrInvalidRunSpec)
	}

	if dispatches == nil {
		return nil, fmt.Errorf("%w: nil run dispatch outbox", agentoscore.ErrInvalidRunSpec)
	}

	return &Router{
		registry:   registry,
		index:      index,
		attempts:   attempts,
		commands:   commands,
		dispatches: dispatches,
	}, nil
}

// WithBackendSelector installs an optional backend policy resolver.
func (r *Router) WithBackendSelector(selector BackendSelector) *Router {
	r.backendSelector = selector

	return r
}

// Start routes a new run to the selected backend and records run ownership.
func (r *Router) Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	prepared, backend, err := r.prepareRunStart(ctx, spec)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	// The acceptance is made durable before the dispatch is attempted: a
	// crash after this point leaves an outbox row, and the relay finishes
	// what the process could not.
	if err := r.dispatches.Enqueue(ctx, &prepared); err != nil {
		return agentos.RunStatus{}, err
	}

	status, claimed, err := r.claimRunStart(ctx, backend, &prepared)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if !claimed {
		return r.settleDispatch(ctx, &status)
	}

	return r.startClaimedRun(ctx, backend, &prepared, nil)
}

// StartPlanNode starts a backend-owned child run and records plan-node
// ownership without first creating a standalone route.
func (r *Router) StartPlanNode(ctx context.Context, planID, nodeID string, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	if err := validatePlanNodeRoute(planID, nodeID); err != nil {
		return agentos.RunStatus{}, err
	}

	prepared, backend, err := r.prepareRunStart(ctx, spec)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	planNode := planNodeRoute{planID: planID, nodeID: nodeID}

	if err := r.dispatches.Enqueue(ctx, &prepared); err != nil {
		return agentos.RunStatus{}, err
	}

	status, claimed, err := r.claimPlanNodeStart(ctx, backend, planNode, &prepared)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if !claimed {
		return r.settleDispatch(ctx, &status)
	}

	return r.startClaimedRun(ctx, backend, &prepared, &planNode)
}

type planNodeRoute struct {
	planID string
	nodeID string
}

func validatePlanNodeRoute(planID, nodeID string) error {
	if planID == "" {
		return fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if nodeID == "" {
		return fmt.Errorf("%w: node id is required", agentoscore.ErrInvalidRunPlan)
	}

	return nil
}

func (r *Router) prepareRunStart(ctx context.Context, spec *agentos.RunSpec) (agentos.RunSpec, AgentBackend, error) {
	if spec == nil {
		return agentos.RunSpec{}, nil, fmt.Errorf("%w: run spec is required", agentoscore.ErrInvalidRunSpec)
	}

	prepared := cloneRunSpec(spec)

	if prepared.RunID == "" {
		return agentos.RunSpec{}, nil, fmt.Errorf("%w: run id is required", agentoscore.ErrInvalidRunSpec)
	}

	if prepared.IdempotencyKey == "" {
		return agentos.RunSpec{}, nil, fmt.Errorf("%w: run idempotency key is required", agentoscore.ErrInvalidRunSpec)
	}

	if err := validateRunSpecScope(&prepared); err != nil {
		return agentos.RunSpec{}, nil, err
	}

	// Version verification starts at the contract stage (总纲 §11): an
	// environment declaration that does not validate is refused at
	// acceptance, before any dispatch, before any outbox row.
	if prepared.Environment != nil {
		if err := prepared.Environment.Validate(); err != nil {
			return agentos.RunSpec{}, nil, err
		}
	}

	selectedBackend, err := r.selectBackend(ctx, &prepared)
	if err != nil {
		return agentos.RunSpec{}, nil, err
	}

	prepared.Backend = selectedBackend

	backend, err := r.registry.Get(prepared.Backend)
	if err != nil {
		return agentos.RunSpec{}, nil, err
	}

	return prepared, backend, nil
}

func (r *Router) claimRunStart(ctx context.Context, backend AgentBackend, spec *agentos.RunSpec) (agentos.RunStatus, bool, error) {
	claimStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: RunBackendLifecycleClaiming}

	existing, exists, err := r.index.GetRunBackend(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, false, err
	}

	if exists {
		return r.resolveExistingRunStart(ctx, backend, spec, &claimStatus, &existing)
	}

	if err := r.index.Bind(ctx, spec, &claimStatus); err != nil {
		return agentos.RunStatus{}, false, err
	}

	return agentos.RunStatus{}, true, nil
}

func (r *Router) claimPlanNodeStart(
	ctx context.Context,
	backend AgentBackend,
	route planNodeRoute,
	spec *agentos.RunSpec,
) (agentos.RunStatus, bool, error) {
	claimStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: RunBackendLifecycleClaiming}

	existing, exists, err := r.index.GetRunBackend(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, false, err
	}

	if exists {
		return r.resolveExistingPlanNodeStart(ctx, backend, route, spec, &claimStatus, &existing)
	}

	if err := r.index.BindPlanNode(ctx, route.planID, route.nodeID, spec, &claimStatus); err != nil {
		return agentos.RunStatus{}, false, err
	}

	return agentos.RunStatus{}, true, nil
}

func (r *Router) startClaimedRun(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	planNode *planNodeRoute,
) (agentos.RunStatus, error) {
	status, err := r.dispatchRun(ctx, backend, spec)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	status, err = normalizeOwnedRunStatus(spec.RunID, &status)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if planNode != nil {
		err = r.index.BindPlanNode(ctx, planNode.planID, planNode.nodeID, spec, &status)
	} else {
		err = r.index.Bind(ctx, spec, &status)
	}

	if err != nil {
		return agentos.RunStatus{}, err
	}

	return r.settleDispatch(ctx, &status)
}

// settleDispatch drops the dispatch intent whose acceptance is settled. A
// settlement that cannot be recorded fails the call: the row stays and the
// relay re-drives it — at-least-once, never at-most-once, and the re-drive
// itself is idempotent through the attempt protocol.
func (r *Router) settleDispatch(ctx context.Context, status *agentos.RunStatus) (agentos.RunStatus, error) {
	if err := r.dispatches.Complete(ctx, status.RunID); err != nil {
		return agentos.RunStatus{}, err
	}

	return *status, nil
}

// dispatchRun performs one actual dispatch of a run through the attempt
// record: the intent is stored before the remote call, and the attempt is
// settled by what the dispatch actually produced — a receipt, a definitive
// pre-flight refusal, or an explicit unknown. The attempt id is derived from
// the run id, so a replay of the same logical dispatch converges on the same
// attempt and never starts a second remote execution unbidden.
func (r *Router) dispatchRun(ctx context.Context, backend AgentBackend, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	attempt := &agentos.RunAttempt{
		AttemptID: agentos.AttemptIDForRun(spec.RunID, 1),
		RunID:     spec.RunID,
		AccountID: spec.AccountID,
		ProjectID: spec.ProjectID,
		Backend:   spec.Backend,
	}

	claimed, existing, err := r.attempts.ClaimDispatch(ctx, attempt)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if !claimed {
		return r.reconcileAttempt(ctx, backend, spec, existing)
	}

	// An unsettled attempt is reconciled, never gated over: it may be
	// running with a delivered cancel still in flight, and only the
	// backend's own answer may say otherwise. A fresh claim is where the
	// applied-cancel fact decides — no dispatch is made, and the claim is
	// released as a definitive non-dispatch.
	gated, err := r.dispatchGatedByCancel(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if gated {
		if recErr := r.attempts.RecordFailed(ctx, attempt.AttemptID); recErr != nil {
			return agentos.RunStatus{}, recErr
		}

		return canceledStartStatus(spec.RunID), nil
	}

	return r.dispatchClaimedAttempt(ctx, backend, spec, attempt.AttemptID)
}

// dispatchClaimedAttempt makes the remote call and settles the attempt by
// its outcome. A receipt that cannot be recorded fails the start — the
// caller retries and the probe path settles the attempt from the backend's
// own answer, which is why a lost settlement never becomes a lost dispatch.
func (r *Router) dispatchClaimedAttempt(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	attemptID string,
) (agentos.RunStatus, error) {
	status, err := backend.Start(ctx, spec)

	switch {
	case err == nil:
		if recErr := r.attempts.RecordReceipt(ctx, attemptID, ""); recErr != nil {
			return agentos.RunStatus{}, recErr
		}

		return status, nil
	case errors.Is(err, agentoscore.ErrInvalidRunSpec):
		// A validation refusal happens before any remote call: the dispatch
		// definitively did not start.
		if recErr := r.attempts.RecordFailed(ctx, attemptID); recErr != nil {
			return agentos.RunStatus{}, errors.Join(err, recErr)
		}

		return agentos.RunStatus{}, err
	default:
		// Every other failure leaves the outcome unresolved — the call may
		// have reached the backend. Record it as such; the run is never
		// re-dispatched on a maybe.
		if recErr := r.attempts.RecordUnknown(ctx, attemptID); recErr != nil {
			return agentos.RunStatus{}, errors.Join(fmt.Errorf("%w: %w", agentoscore.ErrAttemptDispatchUnknown, err), recErr)
		}

		return agentos.RunStatus{}, fmt.Errorf("%w: %w", agentoscore.ErrAttemptDispatchUnknown, err)
	}
}

// reconcileAttempt answers a start whose attempt already exists. The
// recorded dispatch state decides; where it is unresolved, the backend's own
// answers settle what the lost response could not.
func (r *Router) reconcileAttempt(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	existing *agentos.RunAttempt,
) (agentos.RunStatus, error) {
	switch existing.DispatchState {
	case agentos.AttemptStarted:
		// The dispatch reached the backend; answer from it, not from a
		// second dispatch.
		status, err := backend.Status(ctx, spec.RunID)
		if err != nil {
			return agentos.RunStatus{}, fmt.Errorf("router - reconcile started attempt %s: %w", existing.AttemptID, err)
		}

		return normalizeOwnedRunStatus(spec.RunID, &status)
	case agentos.AttemptDispatching, agentos.AttemptUnknown:
		return r.probeUnsettledAttempt(ctx, backend, spec, existing)
	case agentos.AttemptFailed:
		// Unreachable through ClaimDispatch — a failed attempt is claimable
		// and would have been claimed. Refuse rather than dispatch anyway.
		return agentos.RunStatus{}, fmt.Errorf(
			"%w: attempt %s is settled failed and must be re-claimed",
			agentoscore.ErrAttemptDispatchUnknown, existing.AttemptID,
		)
	}

	return agentos.RunStatus{}, fmt.Errorf("%w: attempt %s in unknown dispatch state %q",
		agentoscore.ErrAttemptDispatchUnknown, existing.AttemptID, existing.DispatchState)
}

// probeUnsettledAttempt resolves a dispatch whose intent is stored but whose
// outcome is not: it asks the backend. Located — the dispatch reached it, and
// the receipt the lost response never delivered is recorded now. Definitively
// absent past the dispatch lease — no execution exists there, so the same
// attempt is re-armed and dispatched. Anything else — unreachable, or a
// backend whose negative is not trustworthy — stays explicitly unknown.
func (r *Router) probeUnsettledAttempt(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	existing *agentos.RunAttempt,
) (agentos.RunStatus, error) {
	if time.Since(existing.DispatchedAt) < attemptDispatchLease {
		return agentos.RunStatus{}, fmt.Errorf(
			"%w: attempt %s dispatched at %s may still be in flight",
			agentoscore.ErrAttemptDispatchUnknown, existing.AttemptID, existing.DispatchedAt.Format(time.RFC3339),
		)
	}

	status, err := backend.Status(ctx, spec.RunID)

	switch {
	case err == nil:
		if recErr := r.attempts.RecordReceipt(ctx, existing.AttemptID, ""); recErr != nil {
			return agentos.RunStatus{}, recErr
		}

		return normalizeOwnedRunStatus(spec.RunID, &status)
	case errors.Is(err, agentoscore.ErrRunNotFound):
		// The backend's own negative, after the lease: the stored dispatch
		// never started — re-arm it, unless the cancel gate says otherwise.
		return r.rearmAbsentAttempt(ctx, backend, spec, existing)
	default:
		return agentos.RunStatus{}, fmt.Errorf(
			"%w: attempt %s could not be located at the backend: %w",
			agentoscore.ErrAttemptDispatchUnknown, existing.AttemptID, err,
		)
	}
}

// dispatchGatedByCancel reports whether a cancel command for the run has
// been handed to its owner — delivered, or already observed: the
// architecture's "若取消已被应用则不派发". An accepted-but-undelivered cancel
// is not yet applied: dispatch proceeds and the delivery path races it
// normally. Refused and failed cancels are not the run's withdrawal.
//
// For a delivered cancel the gate itself is the observation: no dispatch is
// made for this run, so the run will not run through this gate, and the
// command settles to effect_observed here rather than dangling — the gate
// runs only where dispatch is about to be made or re-armed, so a running
// attempt is never settled from here.
func (r *Router) dispatchGatedByCancel(ctx context.Context, runID string) (bool, error) {
	commands, err := r.commands.ListRunCommands(ctx, runID)
	if err != nil {
		return false, err
	}

	for i := range commands {
		if commands[i].Operation != agentoscore.ControlCancel {
			continue
		}

		switch commands[i].State {
		case agentos.CommandEffectObserved:
			return true, nil
		case agentos.CommandDelivered:
			if err := r.commands.MarkEffectObserved(ctx, commands[i].CommandID); err != nil {
				return false, err
			}

			return true, nil
		}
	}

	return false, nil
}

// canceledStartStatus is the honest answer when dispatch is skipped for a
// recorded cancel: no execution exists anywhere to be asked, and the
// recorded command is why.
func canceledStartStatus(runID string) agentos.RunStatus {
	return agentos.RunStatus{
		RunID:          runID,
		LifecycleState: lifecycleCanceled,
		Reason:         "dispatch skipped: a delivered cancel is recorded for this run",
		UpdatedAt:      time.Now(),
	}
}

// rearmAbsentAttempt re-arms an attempt the backend definitively reported
// absent: the absence is recorded, the cancel gate is consulted — a cancel
// handed to the run's owner while the lost dispatch unraveled means the
// re-arm dispatches nothing — and the same attempt identity is claimed and
// dispatched.
func (r *Router) rearmAbsentAttempt(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	existing *agentos.RunAttempt,
) (agentos.RunStatus, error) {
	if recErr := r.attempts.RecordFailed(ctx, existing.AttemptID); recErr != nil {
		return agentos.RunStatus{}, recErr
	}

	gated, err := r.dispatchGatedByCancel(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if gated {
		return canceledStartStatus(spec.RunID), nil
	}

	claimed, reclaimed, err := r.attempts.ClaimDispatch(ctx, &agentos.RunAttempt{
		AttemptID: existing.AttemptID,
		RunID:     spec.RunID,
		AccountID: spec.AccountID,
		ProjectID: spec.ProjectID,
		Backend:   spec.Backend,
	})
	if err != nil {
		return agentos.RunStatus{}, err
	}

	if !claimed {
		return r.reconcileAttempt(ctx, backend, spec, reclaimed)
	}

	return r.dispatchClaimedAttempt(ctx, backend, spec, existing.AttemptID)
}

// GetRunAttempts returns a run's dispatch attempts oldest-first: the durable
// record of which backends were actually called, and what each dispatch
// provably produced. The reference is ownership-checked like every other
// by-id read: a caller reaches attempts only through the recorded ownership
// of the run they name.
func (r *Router) GetRunAttempts(ctx context.Context, ref agentos.RunRef) ([]agentos.RunAttempt, error) {
	if _, err := r.backendForRun(ctx, ref); err != nil {
		return nil, err
	}

	return r.attempts.ListRunAttempts(ctx, ref.RunID)
}

func (r *Router) resolveExistingRunStart(
	ctx context.Context,
	backend AgentBackend,
	spec *agentos.RunSpec,
	claimStatus *agentos.RunStatus,
	existing *agentos.RunBackendOwnership,
) (agentos.RunStatus, bool, error) {
	requested := RunBackendIndexRecordFromRunSpec(spec, claimStatus)
	existingRecord := RunBackendIndexRecordFromOwnership(existing)

	if err := ValidateRunBackendIndexIdempotency(&existingRecord, &requested); err != nil {
		return agentos.RunStatus{}, false, err
	}

	if existing.LifecycleState == RunBackendLifecycleClaiming {
		return agentos.RunStatus{}, true, nil
	}

	status, err := backend.Status(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, false, err
	}

	normalized, err := normalizeOwnedRunStatus(spec.RunID, &status)

	return normalized, false, err
}

func (r *Router) resolveExistingPlanNodeStart(
	ctx context.Context,
	backend AgentBackend,
	route planNodeRoute,
	spec *agentos.RunSpec,
	claimStatus *agentos.RunStatus,
	existing *agentos.RunBackendOwnership,
) (agentos.RunStatus, bool, error) {
	requested := RunBackendIndexRecordFromPlanNode(route.planID, route.nodeID, spec, claimStatus)
	existingRecord := RunBackendIndexRecordFromOwnership(existing)

	if err := ValidateRunBackendIndexIdempotency(&existingRecord, &requested); err != nil {
		return agentos.RunStatus{}, false, err
	}

	if existing.LifecycleState == RunBackendLifecycleClaiming {
		return agentos.RunStatus{}, true, nil
	}

	status, err := backend.Status(ctx, spec.RunID)
	if err != nil {
		return agentos.RunStatus{}, false, err
	}

	normalized, err := normalizeOwnedRunStatus(spec.RunID, &status)

	return normalized, false, err
}

func validateRunSpecScope(spec *agentos.RunSpec) error {
	if spec.AccountID == "" {
		return fmt.Errorf("%w: account id is required", agentoscore.ErrInvalidRunSpec)
	}

	if spec.ProjectID == "" {
		return fmt.Errorf("%w: project id is required", agentoscore.ErrInvalidRunSpec)
	}

	return nil
}

func normalizeOwnedRunStatus(runID string, status *agentos.RunStatus) (agentos.RunStatus, error) {
	if status == nil {
		return agentos.RunStatus{}, fmt.Errorf("%w: run status is required", agentoscore.ErrInvalidRunSpec)
	}

	if status.RunID == "" {
		status.RunID = runID
	}

	if status.RunID != runID {
		return agentos.RunStatus{}, fmt.Errorf("%w: backend returned run id %q for requested run %q", agentoscore.ErrInvalidRunSpec, status.RunID, runID)
	}

	return *status, nil
}

func (r *Router) selectBackend(ctx context.Context, spec *agentos.RunSpec) (agentos.BackendRef, error) {
	if spec.Backend.Kind != "" || spec.Backend.Name != "" {
		if err := validateBackendRef(spec.Backend); err != nil {
			return agentos.BackendRef{}, err
		}

		return spec.Backend, nil
	}

	if r.backendSelector == nil {
		return agentos.BackendRef{}, fmt.Errorf("%w: backend is required", agentoscore.ErrInvalidBackendRef)
	}

	ref, err := r.backendSelector.Select(ctx, spec)
	if err != nil {
		return agentos.BackendRef{}, err
	}

	if err := validateBackendRef(ref); err != nil {
		return agentos.BackendRef{}, err
	}

	return ref, nil
}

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
