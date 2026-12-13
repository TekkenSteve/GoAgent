//go:build postgres_integration

package persistent

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosaction"
)

func TestAgentOSActionPostgresCASOneWinner(t *testing.T) {
	t.Parallel()
	ctx, pg, suffix := newAgentOSPlanPostgresIntegrationDB(t)
	store := NewAgentOSActionRepo(pg)
	runtime, err := agentosaction.NewRuntime(store)
	if err != nil {
		t.Fatal(err)
	}
	spec := postgresIntegrationActionSpec(suffix, postgresIntegrationResource(suffix), "")
	expected, err := runtime.RequestAction(ctx, &spec)
	if err != nil {
		t.Fatal(err)
	}
	const contenders = 8
	start := make(chan struct{})
	results := make(chan error, contenders)
	var workers sync.WaitGroup
	for i := range contenders {
		workers.Go(func() {
			<-start
			next := expected
			next.LifecycleState = agentos.ActionCanceled
			_, err := store.UpdateActionStatus(ctx, &expected, &next, fmt.Sprintf("cas-%d", i))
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

func TestAgentOSActionPostgresApprovalDeadlineAndExpiryCAS(t *testing.T) {
	t.Parallel()
	ctx, pg, suffix := newAgentOSPlanPostgresIntegrationDB(t)
	store := NewAgentOSActionRepo(pg)
	spec := postgresIntegrationActionSpec(suffix, postgresIntegrationResource(suffix), "")
	spec.DryRunRequired = false
	spec.ApprovalRequired = true
	spec.ApprovalTimeoutSeconds = 1
	expected := agentos.GovernedActionStatus{ActionID: spec.ActionID, AccountID: spec.AccountID, ProjectID: spec.ProjectID, LifecycleState: agentos.ActionWaitingApproval, ApprovalState: agentos.ActionApprovalPending, UpdatedAt: time.Now().UTC().Add(-time.Hour)}
	expected, _, err := store.CreateAction(ctx, &spec, &expected)
	if err != nil {
		t.Fatal(err)
	}
	approved := expected
	approved.ApprovalState = agentos.ActionApprovalApproved
	approved.LifecycleState = agentos.ActionReady
	if _, err := store.UpdateActionStatus(ctx, &expected, &approved, "late"); !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("late approval: %v", err)
	}
	if _, exists, err := store.ReplayActionStatus(ctx, actionRefFromPlatformSpec(&spec), "late"); err != nil || exists {
		t.Fatalf("failed CAS claim exists=%v, err=%v", exists, err)
	}
	canceled := expected
	canceled.LifecycleState = agentos.ActionCanceled
	canceled.UpdatedAt = time.Now().UTC()
	if _, err := store.UpdateActionStatus(ctx, &expected, &canceled, "cancel"); err != nil {
		t.Fatal(err)
	}
	expired := canceled
	expired.ApprovalState = agentos.ActionApprovalRejected
	if _, applied, err := store.ExpireApproval(ctx, &spec, &expected, &expired, "expiry"); err != nil || applied {
		t.Fatalf("stale expiry applied=%v, err=%v", applied, err)
	}
	replayed, err := store.UpdateActionStatus(ctx, &expected, &canceled, "cancel")
	if err != nil || replayed.LifecycleState != agentos.ActionCanceled {
		t.Fatalf("replay=%#v, err=%v", replayed, err)
	}
}

func TestAgentOSActionPostgresApprovalDeadlineAfterLockWait(t *testing.T) {
	t.Parallel()
	ctx, pg, suffix := newAgentOSPlanPostgresIntegrationDB(t)
	store := NewAgentOSActionRepo(pg)
	spec := postgresIntegrationActionSpec(suffix, postgresIntegrationResource(suffix), "")
	spec.DryRunRequired = false
	spec.ApprovalRequired = true
	spec.ApprovalTimeoutSeconds = 1
	expected := agentos.GovernedActionStatus{ActionID: spec.ActionID, AccountID: spec.AccountID, ProjectID: spec.ProjectID, LifecycleState: agentos.ActionWaitingApproval, ApprovalState: agentos.ActionApprovalPending, UpdatedAt: time.Now().UTC()}
	expected, _, err := store.CreateAction(ctx, &spec, &expected)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { errcheckIgnore(tx.Rollback(ctx)) }()
	if _, err := store.table.queries.WithTx(tx).LockGovernedActionProjection(ctx, sqlcgen.LockGovernedActionProjectionParams{ActionID: spec.ActionID, AccountID: spec.AccountID, ProjectID: spec.ProjectID}); err != nil {
		t.Fatal(err)
	}
	approved := expected
	approved.ApprovalState = agentos.ActionApprovalApproved
	approved.LifecycleState = agentos.ActionReady
	done := make(chan error, 1)
	go func() { _, err := store.UpdateActionStatus(ctx, &expected, &approved, "lock-wait"); done <- err }()
	// Hold an unchanged row beyond its deadline: the CAS must check the clock
	// after acquiring the lock, even though the expected document still matches.
	timer := time.NewTimer(time.Until(expected.UpdatedAt.Add(2 * time.Second)))
	defer timer.Stop()
	select {
	case err := <-done:
		t.Fatalf("approval escaped held row lock: %v", err)
	case <-timer.C:
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, agentoscore.ErrInvalidGovernedAction) {
		t.Fatalf("late approval after lock wait: %v", err)
	}
}
