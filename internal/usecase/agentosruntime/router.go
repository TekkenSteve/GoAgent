package agentosruntime

import (
	"context"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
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
