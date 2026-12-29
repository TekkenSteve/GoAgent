package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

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
