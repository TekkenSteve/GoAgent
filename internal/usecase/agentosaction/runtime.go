package agentosaction

import (
	"context"
	"fmt"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
)

// Runtime coordinates governed action lifecycle state.
type Runtime struct {
	store Store
}

// NewRuntime creates a generic governed action use case.
func NewRuntime(store Store) (*Runtime, error) {
	if store == nil {
		return nil, fmt.Errorf("%w: action store is required", agentoscore.ErrInvalidGovernedActionScope)
	}

	return &Runtime{store: store}, nil
}

// RequestAction claims one governed action and returns its initial lifecycle
// projection.
func (r *Runtime) RequestAction(ctx context.Context, spec *agentos.GovernedActionSpec) (agentos.GovernedActionStatus, error) {
	if err := agentos.ValidateGovernedActionSpec(spec); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	status := initialActionStatus(spec)

	status, _, err := r.store.CreateAction(ctx, spec, &status)

	return status, err
}

// StatusAction returns the latest action projection.
func (r *Runtime) StatusAction(ctx context.Context, ref agentos.ActionRef) (agentos.GovernedActionStatus, error) {
	_, status, exists, err := r.store.GetAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if !exists {
		return agentos.GovernedActionStatus{}, fmt.Errorf("%w: action %q not found", agentoscore.ErrInvalidGovernedActionScope, ref.ActionID)
	}

	return status, nil
}

// ListActions returns action projections for a tenant-scoped query.
func (r *Runtime) ListActions(ctx context.Context, scope *agentos.ActionScope) ([]agentos.GovernedActionStatus, error) {
	if err := agentos.ValidateActionScope(scope); err != nil {
		return nil, err
	}

	return r.store.ListActions(ctx, scope)
}

// RecordActionDryRun records a non-mutating preview result.
func (r *Runtime) RecordActionDryRun(
	ctx context.Context,
	ref agentos.ActionRef,
	result *agentos.ActionDryRunResult,
) (agentos.GovernedActionStatus, error) {
	spec, status, err := r.requireAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if err := validateDryRunResult(result); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if replayed, ok, err := r.replayActionStatus(ctx, ref, result.IdempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, err
	} else if ok {
		return replayed, nil
	}

	if status.LifecycleState != agentos.ActionWaitingDryRun || status.DryRunState != agentos.ActionDryRunPending {
		return agentos.GovernedActionStatus{}, fmt.Errorf("%w: action %q does not require dry-run", agentoscore.ErrInvalidGovernedAction, ref.ActionID)
	}

	next := status

	next.Risk = result.Risk
	if next.Risk.Level == "" {
		next.Risk = status.Risk
	}

	next.UpdatedAt = time.Now().UTC()
	if result.Succeeded {
		next.DryRunState = agentos.ActionDryRunSucceeded
		next.LifecycleState = lifecycleAfterDryRun(&spec)
	} else {
		next.DryRunState = agentos.ActionDryRunFailed
		next.LifecycleState = agentos.ActionFailed
		next.ExecutionState = agentos.ActionExecutionFailed
		next.Reason = result.Summary
	}

	return r.store.UpdateActionStatus(ctx, &status, &next, result.IdempotencyKey)
}

// ResolveActionApproval records approval gate resolution. The decision must
// name the actor who made it — who approved is the audit fact the governance
// trail exists to carry — and the requester of an action can never be the one
// who resolves its gate: a self-approved action is an ungoverned one.
func (r *Runtime) ResolveActionApproval(
	ctx context.Context,
	ref agentos.ActionRef,
	decision *agentos.ActionApprovalDecision,
) (agentos.GovernedActionStatus, error) {
	spec, status, err := r.requireAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if err := validateApprovalDecision(decision); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if replayed, ok, err := r.replayActionStatus(ctx, ref, decision.IdempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, err
	} else if ok {
		return replayed, nil
	}

	if err := validateApprovalActor(&spec, &status, decision); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	next := status

	now := time.Now().UTC()
	if approvalDeadlinePassed(&spec, &status, now) {
		return agentos.GovernedActionStatus{}, fmt.Errorf("%w: approval deadline passed", agentoscore.ErrInvalidGovernedAction)
	}

	next.UpdatedAt = now
	if decision.Approved {
		next.ApprovalState = agentos.ActionApprovalApproved
		next.LifecycleState = lifecycleAfterApproval(&spec, next.DryRunState)
	} else {
		next.ApprovalState = agentos.ActionApprovalRejected
		next.LifecycleState = agentos.ActionCanceled
		next.Reason = decision.Reason
	}

	return r.store.UpdateActionStatus(ctx, &status, &next, decision.IdempotencyKey)
}

// CompleteAction records the external execution outcome.
func (r *Runtime) CompleteAction(
	ctx context.Context,
	ref agentos.ActionRef,
	result *agentos.ActionExecutionResult,
) (agentos.GovernedActionStatus, error) {
	_, status, err := r.requireAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if err := validateExecutionResult(result); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if replayed, ok, err := r.replayActionStatus(ctx, ref, result.IdempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, err
	} else if ok {
		return replayed, nil
	}

	if !actionReadyForExecution(&status) {
		return agentos.GovernedActionStatus{}, fmt.Errorf("%w: action %q is not ready for execution", agentoscore.ErrInvalidGovernedAction, ref.ActionID)
	}

	next := status

	next.UpdatedAt = time.Now().UTC()
	if result.Succeeded {
		next.LifecycleState = agentos.ActionExecuted
		next.ExecutionState = agentos.ActionExecutionSucceeded
	} else {
		next.LifecycleState = agentos.ActionFailed
		next.ExecutionState = agentos.ActionExecutionFailed
		next.Reason = result.Summary
	}

	return r.store.UpdateActionStatus(ctx, &status, &next, result.IdempotencyKey)
}

// CancelAction records an action cancellation.
func (r *Runtime) CancelAction(
	ctx context.Context,
	ref agentos.ActionRef,
	req *agentos.ActionCancelRequest,
) (agentos.GovernedActionStatus, error) {
	_, status, err := r.requireAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if err := validateCancelRequest(req); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if replayed, ok, err := r.replayActionStatus(ctx, ref, req.IdempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, err
	} else if ok {
		return replayed, nil
	}

	if actionTerminal(&status) {
		return agentos.GovernedActionStatus{}, fmt.Errorf("%w: action %q is already executed", agentoscore.ErrInvalidGovernedAction, ref.ActionID)
	}

	next := status
	next.LifecycleState = agentos.ActionCanceled
	next.Reason = req.Reason
	next.UpdatedAt = time.Now().UTC()

	return r.store.UpdateActionStatus(ctx, &status, &next, req.IdempotencyKey)
}

// ExpiredApproval pairs a pending action whose approval window closed with
// the status it was waiting in, so callers can observe what the sweep saw.
type ExpiredApproval struct {
	Spec   agentos.GovernedActionSpec
	Status agentos.GovernedActionStatus
}

// ExpirePendingApprovals resolves every approval whose deadline passed: the
// pending approval becomes system-rejected and the action canceled. A
// governed action that can wait forever is a governance bypass, not a gate.
// Each expiry is idempotent through its stable transition key, and the store
// applies it conditionally — a concurrent human decision always wins over
// the sweep. Expired returns the actions this call actually canceled.
func (r *Runtime) ExpirePendingApprovals(ctx context.Context, now time.Time) (expired []ExpiredApproval, err error) {
	pending, err := r.store.ListActionsApprovalExpired(ctx, now)
	if err != nil {
		return nil, err
	}

	if len(pending) == 0 {
		return nil, nil
	}

	expired = make([]ExpiredApproval, 0, len(pending))

	for i := range pending {
		item := pending[i]

		next := item.Status
		next.ApprovalState = agentos.ActionApprovalRejected
		next.LifecycleState = agentos.ActionCanceled
		next.Reason = approvalTimeoutReason(&item.Spec, &item.Status)
		next.UpdatedAt = actionTimestamp(now)

		final, applied, err := r.store.ExpireApproval(ctx, &item.Spec, &item.Status, &next, ApprovalExpiryIdempotencyKey(item.Spec.ActionID))
		if err != nil {
			return expired, err
		}

		if !applied {
			continue
		}

		expired = append(expired, ExpiredApproval{Spec: item.Spec, Status: final})
	}

	return expired, nil
}

// ApprovalExpiryIdempotencyKey mints the stable key for one action's timeout
// rejection, so a replayed sweep records the same decision instead of a
// second transition.
func ApprovalExpiryIdempotencyKey(actionID string) string {
	return "approval-timeout:" + actionID
}

// approvalTimeoutReason names the window that closed: the deadline is when
// the action entered waiting_approval plus the configured timeout.
func approvalTimeoutReason(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus) string {
	deadline := status.UpdatedAt.Add(time.Duration(spec.ApprovalTimeoutSeconds) * time.Second)

	return fmt.Sprintf("approval timed out after %ds (deadline %s)", spec.ApprovalTimeoutSeconds, deadline.UTC().Format(time.RFC3339))
}

func (r *Runtime) requireAction(
	ctx context.Context,
	ref agentos.ActionRef,
) (agentos.GovernedActionSpec, agentos.GovernedActionStatus, error) {
	if err := agentos.ValidateActionRef(ref); err != nil {
		return agentos.GovernedActionSpec{}, agentos.GovernedActionStatus{}, err
	}

	spec, status, exists, err := r.store.GetAction(ctx, ref)
	if err != nil {
		return agentos.GovernedActionSpec{}, agentos.GovernedActionStatus{}, err
	}

	if !exists {
		return agentos.GovernedActionSpec{}, agentos.GovernedActionStatus{}, fmt.Errorf("%w: action %q not found", agentoscore.ErrInvalidGovernedActionScope, ref.ActionID)
	}

	return spec, status, nil
}

// replayActionStatus answers a transition replay: a key that already
// recorded a status returns it unchanged, before any state precondition can
// reject the call the replay legitimately repeats.
func (r *Runtime) replayActionStatus(ctx context.Context, ref agentos.ActionRef, idempotencyKey string) (agentos.GovernedActionStatus, bool, error) {
	if idempotencyKey == "" {
		return agentos.GovernedActionStatus{}, false, nil
	}

	return r.store.ReplayActionStatus(ctx, ref, idempotencyKey)
}

func initialActionStatus(spec *agentos.GovernedActionSpec) agentos.GovernedActionStatus {
	now := time.Now().UTC()
	status := agentos.GovernedActionStatus{
		ActionID:       spec.ActionID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		ProcessID:      spec.ProcessID,
		Resource:       spec.Resource,
		Kind:           spec.Kind,
		LifecycleState: agentos.ActionReady,
		ExecutionState: agentos.ActionExecutionPending,
		Risk:           spec.Risk,
		UpdatedAt:      now,
	}

	if spec.DryRunRequired {
		status.DryRunState = agentos.ActionDryRunPending
		status.LifecycleState = agentos.ActionWaitingDryRun
	}

	if spec.ApprovalRequired {
		status.ApprovalState = agentos.ActionApprovalPending
		if !spec.DryRunRequired {
			status.LifecycleState = agentos.ActionWaitingApproval
		}
	}

	return status
}

func lifecycleAfterDryRun(spec *agentos.GovernedActionSpec) string {
	if spec.ApprovalRequired {
		return agentos.ActionWaitingApproval
	}

	return agentos.ActionReady
}

func lifecycleAfterApproval(spec *agentos.GovernedActionSpec, dryRunState string) string {
	if spec.DryRunRequired && dryRunState != agentos.ActionDryRunSucceeded {
		return agentos.ActionWaitingDryRun
	}

	return agentos.ActionReady
}

func actionReadyForExecution(status *agentos.GovernedActionStatus) bool {
	if status.LifecycleState != agentos.ActionReady && status.LifecycleState != agentos.ActionExecuting {
		return false
	}

	if status.DryRunState != "" && status.DryRunState != agentos.ActionDryRunSucceeded {
		return false
	}

	if status.ApprovalState != "" && status.ApprovalState != agentos.ActionApprovalApproved {
		return false
	}

	return true
}

func validateDryRunResult(result *agentos.ActionDryRunResult) error {
	if result == nil {
		return fmt.Errorf("%w: dry-run result is required", agentoscore.ErrInvalidGovernedAction)
	}

	if result.IdempotencyKey == "" {
		return fmt.Errorf("%w: dry-run idempotency key is required", agentoscore.ErrInvalidGovernedAction)
	}

	return nil
}

func validateApprovalDecision(decision *agentos.ActionApprovalDecision) error {
	if decision == nil {
		return fmt.Errorf("%w: approval decision is required", agentoscore.ErrInvalidGovernedAction)
	}

	if decision.IdempotencyKey == "" {
		return fmt.Errorf("%w: approval idempotency key is required", agentoscore.ErrInvalidGovernedAction)
	}

	return nil
}

func validateExecutionResult(result *agentos.ActionExecutionResult) error {
	if result == nil {
		return fmt.Errorf("%w: execution result is required", agentoscore.ErrInvalidGovernedAction)
	}

	if result.IdempotencyKey == "" {
		return fmt.Errorf("%w: execution idempotency key is required", agentoscore.ErrInvalidGovernedAction)
	}

	return nil
}

func validateCancelRequest(req *agentos.ActionCancelRequest) error {
	if req == nil {
		return fmt.Errorf("%w: cancel request is required", agentoscore.ErrInvalidGovernedAction)
	}

	if req.IdempotencyKey == "" {
		return fmt.Errorf("%w: cancel idempotency key is required", agentoscore.ErrInvalidGovernedAction)
	}

	return nil
}

func actionTimestamp(ts time.Time) time.Time {
	if ts.IsZero() {
		return time.Now().UTC()
	}

	return ts
}

func actionTerminal(status *agentos.GovernedActionStatus) bool {
	return status.LifecycleState == agentos.ActionExecuted || status.LifecycleState == agentos.ActionFailed || status.LifecycleState == agentos.ActionCanceled
}

func approvalDeadlinePassed(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus, now time.Time) bool {
	return spec.ApprovalTimeoutSeconds > 0 && !now.Before(status.UpdatedAt.Add(time.Duration(spec.ApprovalTimeoutSeconds)*time.Second))
}

func validateApprovalActor(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus, decision *agentos.ActionApprovalDecision) error {
	if decision.Actor.ActorID == "" {
		return fmt.Errorf("%w: approval decision must name its actor", agentoscore.ErrInvalidGovernedAction)
	}

	if spec.RequestedBy.ActorID != "" && spec.RequestedBy.ActorID == decision.Actor.ActorID {
		return fmt.Errorf("%w: requester %q cannot resolve the approval of their own action", agentoscore.ErrForbidden, decision.Actor.ActorID)
	}

	if status.LifecycleState != agentos.ActionWaitingApproval || status.ApprovalState != agentos.ActionApprovalPending {
		return fmt.Errorf("%w: action %q does not require approval", agentoscore.ErrInvalidGovernedAction, spec.ActionID)
	}

	return nil
}
