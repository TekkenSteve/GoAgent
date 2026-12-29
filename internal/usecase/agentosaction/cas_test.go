package agentosaction

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
)

func TestMemoryStoreCASOneWinner(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	spec := createSampleAction(t, store)

	_, expected, _, err := store.GetAction(t.Context(), actionRefFromSpec(&spec))
	if err != nil {
		t.Fatal(err)
	}

	const contenders = 16

	start := make(chan struct{})
	results := make(chan error, contenders)

	var workers sync.WaitGroup
	for i := range contenders {
		workers.Go(func() {
			<-start

			next := expected
			next.LifecycleState = agentos.ActionCanceled

			_, err := store.UpdateActionStatus(t.Context(), &expected, &next, fmt.Sprintf("cancel-%d", i))
			results <- err
		})
	}

	close(start)
	workers.Wait()
	close(results)

	winners := 0

	for err := range results {
		if err == nil {
			winners++
		} else if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
			t.Fatal(err)
		}
	}

	if winners != 1 {
		t.Fatalf("winners = %d, want 1", winners)
	}
}

func TestRuntimeTerminalActionsRejectNewWrites(t *testing.T) {
	t.Parallel()

	for _, terminal := range []string{agentos.ActionCanceled, agentos.ActionFailed, agentos.ActionExecuted} {
		t.Run(terminal, func(t *testing.T) {
			t.Parallel()

			store := NewMemoryStore()
			spec := sampleActionSpec()
			status := initialActionStatus(&spec)
			status.LifecycleState = terminal

			if _, _, err := store.CreateAction(t.Context(), &spec, &status); err != nil {
				t.Fatal(err)
			}

			runtime, err := NewRuntime(store)
			if err != nil {
				t.Fatal(err)
			}

			requireTerminalWritesRejected(t, runtime, actionRefFromSpec(&spec))
		})
	}
}

func TestRuntimeApprovalRejectsBackdatedDecision(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	spec := sampleActionSpec()
	spec.DryRunRequired = false
	spec.ApprovalTimeoutSeconds = 1
	status := initialActionStatus(&spec)
	status.UpdatedAt = time.Now().UTC().Add(-time.Hour)

	if _, _, err := store.CreateAction(t.Context(), &spec, &status); err != nil {
		t.Fatal(err)
	}

	runtime, err := NewRuntime(store)
	if err != nil {
		t.Fatal(err)
	}

	_, err = runtime.ResolveActionApproval(t.Context(), actionRefFromSpec(&spec), &agentos.ActionApprovalDecision{IdempotencyKey: "backdated", Approved: true, Actor: agentos.ActorRef{ActorID: "other"}, DecidedAt: status.UpdatedAt})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("approval: %v", err)
	}
}

func TestMemoryStoreExpiryRejectsStaleSnapshot(t *testing.T) {
	t.Parallel()

	store := NewMemoryStore()
	spec := sampleActionSpec()
	spec.DryRunRequired = false
	spec.ApprovalTimeoutSeconds = 60

	expected := initialActionStatus(&spec)
	if _, _, err := store.CreateAction(t.Context(), &spec, &expected); err != nil {
		t.Fatal(err)
	}

	approved := expected
	approved.ApprovalState = agentos.ActionApprovalApproved
	approved.LifecycleState = agentos.ActionReady

	if _, err := store.UpdateActionStatus(t.Context(), &expected, &approved, "approve"); err != nil {
		t.Fatal(err)
	}

	expired := expected
	expired.LifecycleState = agentos.ActionCanceled
	expired.ApprovalState = agentos.ActionApprovalRejected
	expired.UpdatedAt = expected.UpdatedAt.Add(time.Hour)

	if _, applied, err := store.ExpireApproval(t.Context(), &spec, &expected, &expired, "expiry"); err != nil || applied {
		t.Fatalf("expiry applied=%v, err=%v", applied, err)
	}
}

func requireTerminalWritesRejected(t *testing.T, runtime *Runtime, ref agentos.ActionRef) {
	t.Helper()

	_, err := runtime.RecordActionDryRun(t.Context(), ref, &agentos.ActionDryRunResult{IdempotencyKey: "dry", Succeeded: true})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("dry-run: %v", err)
	}

	_, err = runtime.ResolveActionApproval(t.Context(), ref, &agentos.ActionApprovalDecision{IdempotencyKey: "approval", Approved: true, Actor: agentos.ActorRef{ActorID: "other"}})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("approval: %v", err)
	}

	_, err = runtime.CancelAction(t.Context(), ref, &agentos.ActionCancelRequest{IdempotencyKey: "cancel"})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("cancel: %v", err)
	}

	_, err = runtime.CompleteAction(t.Context(), ref, &agentos.ActionExecutionResult{IdempotencyKey: "complete", Succeeded: true})
	if !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("complete: %v", err)
	}
}
