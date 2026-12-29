package agentosaction

import (
	"errors"
	"testing"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
)

func TestRuntimeImplementsGovernedActionRuntime(t *testing.T) {
	t.Parallel()

	var _ agentos.GovernedActionRuntime = (*Runtime)(nil)
}

func TestRuntimeRequestActionInitializesGates(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()

	status, err := runtime.RequestAction(t.Context(), &spec)
	if err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	if status.LifecycleState != agentos.ActionWaitingDryRun ||
		status.DryRunState != agentos.ActionDryRunPending ||
		status.ApprovalState != agentos.ActionApprovalPending {
		t.Fatalf("status = %#v, want waiting dry-run with approval pending", status)
	}
}

func TestRuntimeActionLifecycleDryRunApprovalExecute(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	dryRun, err := runtime.RecordActionDryRun(t.Context(), ref, &agentos.ActionDryRunResult{
		IdempotencyKey: "dry-run-1",
		Succeeded:      true,
		RecordedAt:     spec.RequestedAt.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("RecordActionDryRun: %v", err)
	}

	if dryRun.LifecycleState != agentos.ActionWaitingApproval {
		t.Fatalf("dry-run lifecycle = %q, want waiting approval", dryRun.LifecycleState)
	}

	approved, err := runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{
		IdempotencyKey: "approval-1",
		Approved:       true,
		Actor:          agentos.ActorRef{Kind: "user", ActorID: "approver-1"},
		DecidedAt:      spec.RequestedAt.Add(2 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ResolveActionApproval: %v", err)
	}

	if approved.LifecycleState != agentos.ActionReady {
		t.Fatalf("approved lifecycle = %q, want ready", approved.LifecycleState)
	}

	executed, err := runtime.CompleteAction(t.Context(), ref, &agentos.ActionExecutionResult{
		IdempotencyKey: "execute-1",
		Succeeded:      true,
		RecordedAt:     spec.RequestedAt.Add(3 * time.Minute),
	})
	if err != nil {
		t.Fatalf("CompleteAction: %v", err)
	}

	if executed.LifecycleState != agentos.ActionExecuted || executed.ExecutionState != agentos.ActionExecutionSucceeded {
		t.Fatalf("executed status = %#v, want executed", executed)
	}
}

func TestRuntimeRejectsExecutionBeforeGates(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	_, err := runtime.CompleteAction(t.Context(), ref, &agentos.ActionExecutionResult{
		IdempotencyKey: "execute-1",
		Succeeded:      true,
	})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("CompleteAction error = %v, want ErrInvalidGovernedAction", err)
	}
}

func TestRuntimeCancelAction(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	status, err := runtime.CancelAction(t.Context(), ref, &agentos.ActionCancelRequest{
		IdempotencyKey: "cancel-1",
		Reason:         "operator canceled",
		RequestedAt:    spec.RequestedAt.Add(time.Minute),
	})
	if err != nil {
		t.Fatalf("CancelAction: %v", err)
	}

	if status.LifecycleState != agentos.ActionCanceled {
		t.Fatalf("lifecycle = %q, want canceled", status.LifecycleState)
	}
}

func TestRuntimeListActionsFiltersByLifecycle(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	ready := spec
	ready.ActionID = "action-2"
	ready.IdempotencyKey = "action-key-2"
	ready.DryRunRequired = false
	ready.ApprovalRequired = false

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction gated: %v", err)
	}

	if _, err := runtime.RequestAction(t.Context(), &ready); err != nil {
		t.Fatalf("RequestAction ready: %v", err)
	}

	statuses, err := runtime.ListActions(t.Context(), &agentos.ActionScope{
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		LifecycleState: agentos.ActionReady,
	})
	if err != nil {
		t.Fatalf("ListActions: %v", err)
	}

	if len(statuses) != 1 || statuses[0].ActionID != ready.ActionID {
		t.Fatalf("statuses = %#v, want ready action only", statuses)
	}
}

func TestRuntimeRejectsUnauthenticatedAndSelfApproval(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	spec.DryRunRequired = false
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	_, err := runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{
		IdempotencyKey: "approval-anonymous",
		Approved:       true,
	})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("anonymous approval error = %v, want ErrInvalidGovernedAction", err)
	}

	_, err = runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{
		IdempotencyKey: "approval-self",
		Approved:       true,
		Actor:          spec.RequestedBy,
	})
	if !errors.Is(err, agentoscore.ErrForbidden) {
		t.Fatalf("self-approval error = %v, want ErrForbidden", err)
	}
}

func TestRuntimeExpiresApprovalsPastDeadline(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	spec.DryRunRequired = false
	spec.ApprovalTimeoutSeconds = 600

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	now := time.Now().UTC().Add(601 * time.Second)

	expired, err := runtime.ExpirePendingApprovals(t.Context(), now)
	if err != nil {
		t.Fatalf("ExpirePendingApprovals: %v", err)
	}

	if len(expired) != 1 || expired[0].Status.ActionID != spec.ActionID {
		t.Fatalf("expired = %#v, want the waiting action", expired)
	}

	requireActionCanceledByTimeout(t, runtime, &expired[0].Status, &spec)

	// The stable transition key makes a repeated sweep a replay, not a
	// second transition.
	again, err := runtime.ExpirePendingApprovals(t.Context(), now.Add(time.Minute))
	if err != nil {
		t.Fatalf("ExpirePendingApprovals replay: %v", err)
	}

	if len(again) != 0 {
		t.Fatalf("replayed sweep expired %d action(s), want 0", len(again))
	}
}

// requireActionCanceledByTimeout pins the terminal shape of an expired
// approval: the action is canceled, the approval rejected, and the reason
// names the window that closed.
func requireActionCanceledByTimeout(t *testing.T, runtime *Runtime, expired *agentos.GovernedActionStatus, spec *agentos.GovernedActionSpec) {
	t.Helper()

	if expired.LifecycleState != agentos.ActionCanceled || expired.ApprovalState != agentos.ActionApprovalRejected {
		t.Fatalf("expired status = %#v, want canceled with approval rejected", expired)
	}

	if expired.Reason == "" {
		t.Fatalf("expired status has no reason")
	}

	got, err := runtime.StatusAction(t.Context(), actionRefFromSpec(spec))
	if err != nil {
		t.Fatalf("StatusAction: %v", err)
	}

	if got.LifecycleState != agentos.ActionCanceled {
		t.Fatalf("lifecycle after sweep = %q, want canceled", got.LifecycleState)
	}
}

func TestRuntimeKeepsUnexpiredApprovalsWaiting(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	withTimeout := sampleActionSpec()
	withTimeout.DryRunRequired = false
	withTimeout.ApprovalTimeoutSeconds = 600

	noTimeout := sampleActionSpec()
	noTimeout.ActionID = "action-2"
	noTimeout.IdempotencyKey = "action-key-2"
	noTimeout.DryRunRequired = false

	if _, err := runtime.RequestAction(t.Context(), &withTimeout); err != nil {
		t.Fatalf("RequestAction with timeout: %v", err)
	}

	if _, err := runtime.RequestAction(t.Context(), &noTimeout); err != nil {
		t.Fatalf("RequestAction without timeout: %v", err)
	}

	expired, err := runtime.ExpirePendingApprovals(t.Context(), time.Now().UTC().Add(599*time.Second))
	if err != nil {
		t.Fatalf("ExpirePendingApprovals: %v", err)
	}

	if len(expired) != 0 {
		t.Fatalf("expired %d action(s) before any deadline, want 0", len(expired))
	}

	// A zero timeout means the approval may wait indefinitely: the sweep must
	// never touch it, however far in the future it runs.
	expired, err = runtime.ExpirePendingApprovals(t.Context(), time.Now().UTC().Add(30*24*time.Hour))
	if err != nil {
		t.Fatalf("ExpirePendingApprovals far future: %v", err)
	}

	if len(expired) != 1 || expired[0].Status.ActionID != withTimeout.ActionID {
		t.Fatalf("expired = %#v, want only the timed action", expired)
	}

	untouched, err := runtime.StatusAction(t.Context(), actionRefFromSpec(&noTimeout))
	if err != nil {
		t.Fatalf("StatusAction: %v", err)
	}

	if untouched.LifecycleState != agentos.ActionWaitingApproval {
		t.Fatalf("untimed action lifecycle = %q, want still waiting approval", untouched.LifecycleState)
	}
}

func TestRuntimeExpiryLosesToHumanDecision(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	spec.DryRunRequired = false
	spec.ApprovalTimeoutSeconds = 60
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	// The human decision lands before the sweep runs; a late sweep reports
	// nothing to expire and the action stays approved.
	if _, err := runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{
		IdempotencyKey: "approval-1",
		Approved:       true,
		Actor:          agentos.ActorRef{Kind: "user", ActorID: "approver-1"},
	}); err != nil {
		t.Fatalf("ResolveActionApproval: %v", err)
	}

	expired, err := runtime.ExpirePendingApprovals(t.Context(), spec.RequestedAt.Add(time.Hour))
	if err != nil {
		t.Fatalf("ExpirePendingApprovals: %v", err)
	}

	if len(expired) != 0 {
		t.Fatalf("expired %d approved action(s), want 0", len(expired))
	}

	got, err := runtime.StatusAction(t.Context(), ref)
	if err != nil {
		t.Fatalf("StatusAction: %v", err)
	}

	if got.LifecycleState != agentos.ActionReady || got.ApprovalState != agentos.ActionApprovalApproved {
		t.Fatalf("status after sweep = %#v, want approved and ready", got)
	}
}

// TestRuntimeTransitionsReplayAfterTheirStateMovesOn pins the idempotency
// contract every transition owes: a replay of a transition that already
// applied answers with what it recorded, not a state-precondition failure.
// The governor's settle path depends on this — it replays CompleteAction
// after crashes and retries, when the action is already executed.
func TestRuntimeTransitionsReplayAfterTheirStateMovesOn(t *testing.T) {
	t.Parallel()

	runtime := newSampleRuntime(t)
	spec := sampleActionSpec()
	ref := actionRefFromSpec(&spec)

	if _, err := runtime.RequestAction(t.Context(), &spec); err != nil {
		t.Fatalf("RequestAction: %v", err)
	}

	dryRun, err := runtime.RecordActionDryRun(t.Context(), ref, &agentos.ActionDryRunResult{
		IdempotencyKey: "dry-run-1",
		Succeeded:      true,
	})
	if err != nil {
		t.Fatalf("RecordActionDryRun: %v", err)
	}

	if _, err := runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{
		IdempotencyKey: "approval-1",
		Approved:       true,
		Actor:          agentos.ActorRef{Kind: "user", ActorID: "approver-1"},
	}); err != nil {
		t.Fatalf("ResolveActionApproval: %v", err)
	}

	executed, err := runtime.CompleteAction(t.Context(), ref, &agentos.ActionExecutionResult{
		IdempotencyKey: "execute-1",
		Succeeded:      true,
	})
	if err != nil {
		t.Fatalf("CompleteAction: %v", err)
	}

	replayed, err := runtime.CompleteAction(t.Context(), ref, &agentos.ActionExecutionResult{
		IdempotencyKey: "execute-1",
		Succeeded:      true,
	})
	if err != nil {
		t.Fatalf("CompleteAction replay: %v", err)
	}

	if replayed.LifecycleState != executed.LifecycleState || replayed.ExecutionState != executed.ExecutionState {
		t.Fatalf("replayed execution = %#v, want the recorded %#v", replayed, executed)
	}

	if replayedDryRun, err := runtime.RecordActionDryRun(t.Context(), ref, &agentos.ActionDryRunResult{
		IdempotencyKey: "dry-run-1",
		Succeeded:      true,
	}); err != nil {
		t.Fatalf("RecordActionDryRun replay: %v", err)
	} else if replayedDryRun.UpdatedAt != dryRun.UpdatedAt {
		t.Fatalf("replayed dry-run = %#v, want the recorded %#v", replayedDryRun, dryRun)
	}
}

func newSampleRuntime(t *testing.T) *Runtime {
	t.Helper()

	runtime, err := NewRuntime(NewMemoryStore())
	if err != nil {
		t.Fatalf("NewRuntime: %v", err)
	}

	return runtime
}

func sampleActionSpec() agentos.GovernedActionSpec {
	return agentos.GovernedActionSpec{
		ActionID:       "action-1",
		IdempotencyKey: "action-key-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		ProcessID:      "process-1",
		Resource: agentos.ResourceRef{
			Kind:       "resource-kind",
			ResourceID: "resource-1",
			AccountID:  "acct-1",
			ProjectID:  "proj-1",
		},
		Kind:             "governed-change",
		RequestedBy:      agentos.ActorRef{Kind: "user", ActorID: "requester-1"},
		RequestedAt:      time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC),
		DryRunRequired:   true,
		ApprovalRequired: true,
		Risk: agentos.ActionRiskAssessment{
			Level:  agentos.ActionRiskHigh,
			Reason: "mutates external system",
		},
	}
}

func actionRefFromSpec(spec *agentos.GovernedActionSpec) agentos.ActionRef {
	return agentos.ActionRef{
		ActionID:  spec.ActionID,
		AccountID: spec.AccountID,
		ProjectID: spec.ProjectID,
	}
}
