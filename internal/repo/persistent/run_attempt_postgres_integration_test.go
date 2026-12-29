//go:build postgres_integration

package persistent

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
)

// The run attempt store against a real database: the claim is single-writer
// under concurrency, the guarded transitions refuse what they must, and a
// failed attempt is re-claimable under the same identity — the durable half
// of the dispatch protocol the router drives.

const runAttemptPostgresIntegrationPrefix = "goagent_attempt_it"

func newRunAttemptPostgresIntegrationRepo(t *testing.T) (*RunAttemptRepo, string) {
	t.Helper()

	pgURL := os.Getenv("GOAGENT_POSTGRES_TEST_URL")
	if pgURL == "" {
		t.Fatal("GOAGENT_POSTGRES_TEST_URL is required for postgres_integration tests")
	}

	suffix := postgresIntegrationSuffix(t, runAttemptPostgresIntegrationPrefix)
	isolatedURL, cleanup := createPostgresIntegrationDatabase(
		t,
		pgURL,
		runAttemptPostgresIntegrationPrefix+suffix,
	)
	t.Cleanup(cleanup)

	pg, err := postgres.New(isolatedURL, postgres.MaxPoolSize(8), postgres.ConnAttempts(1), postgres.ConnTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}

	t.Cleanup(pg.Close)

	waitForPostgres(t, pg)

	// The whole chain, exactly what a deployment applies — the attempts
	// table, its guard-railed transitions, and its RLS policy are the
	// migration's, not a test-side imitation.
	applyRLSMigrations(t, pg)

	return NewRunAttemptRepo(pg), "acct-" + suffix
}

func attemptClaim(account, runID string) *agentos.RunAttempt {
	return &agentos.RunAttempt{
		AttemptID: agentos.AttemptIDForRun(runID, 1),
		RunID:     runID,
		AccountID: account,
		ProjectID: "proj-1",
		Backend:   agentos.BackendRef{Kind: agentos.BackendKindDSH, Name: "dsh-main"},
	}
}

func TestRunAttemptClaimIsSingleWriter(t *testing.T) {
	t.Parallel()

	repo, account := newRunAttemptPostgresIntegrationRepo(t)
	ctx := context.Background()
	claim := attemptClaim(account, t.Name())

	const writers = 50

	var (
		wg       sync.WaitGroup
		claimed  = make(chan bool, writers)
		failures = make(chan error, writers)
	)

	start := make(chan struct{})

	for range writers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			got, _, err := repo.ClaimDispatch(ctx, claim)
			claimed <- got

			if err != nil {
				failures <- err
			}
		}()
	}

	close(start)
	wg.Wait()
	close(claimed)
	close(failures)

	for err := range failures {
		t.Fatalf("concurrent claim: %v", err)
	}

	winners := 0

	for got := range claimed {
		if got {
			winners++
		}
	}

	if winners != 1 {
		t.Fatalf("claims won = %d, want exactly 1", winners)
	}

	attempts, err := repo.ListRunAttempts(ctx, claim.RunID)
	if err != nil {
		t.Fatalf("list attempts: %v", err)
	}

	if len(attempts) != 1 || attempts[0].DispatchState != agentos.AttemptDispatching {
		t.Fatalf("attempts = %#v, want one dispatching row", attempts)
	}
}

func TestRunAttemptGuardedTransitions(t *testing.T) {
	t.Parallel()

	repo, account := newRunAttemptPostgresIntegrationRepo(t)
	ctx := context.Background()
	claim := attemptClaim(account, t.Name())

	claimed, existing, err := repo.ClaimDispatch(ctx, claim)
	if err != nil || !claimed || existing != nil {
		t.Fatalf("claim: claimed=%v existing=%v err=%v", claimed, existing, err)
	}

	// A receipt settles the dispatch and records the backend's task id.
	if err := repo.RecordReceipt(ctx, claim.AttemptID, "task-7"); err != nil {
		t.Fatalf("record receipt: %v", err)
	}

	// Settled started: no failure, no unknown, no re-claim.
	if err := repo.RecordFailed(ctx, claim.AttemptID); err == nil {
		t.Fatal("record failed on started attempt: want refused")
	}

	if err := repo.RecordUnknown(ctx, claim.AttemptID); err == nil {
		t.Fatal("record unknown on started attempt: want refused")
	}

	if claimed, existing, err := repo.ClaimDispatch(ctx, claim); err != nil || claimed || existing.DispatchState != agentos.AttemptStarted {
		t.Fatalf("re-claim started: claimed=%v existing=%v err=%v", claimed, existing, err)
	}

	// A second receipt keeps the first task id and receipt time.
	before, err := repo.ListRunAttempts(ctx, claim.RunID)
	if err != nil || len(before) != 1 {
		t.Fatalf("list before second receipt: attempts=%d err=%v", len(before), err)
	}

	firstReceipt := before[0].ReceiptAt

	if err := repo.RecordReceipt(ctx, claim.AttemptID, ""); err != nil {
		t.Fatalf("second receipt: %v", err)
	}

	after, err := repo.ListRunAttempts(ctx, claim.RunID)
	if err != nil || len(after) != 1 {
		t.Fatalf("list after second receipt: attempts=%d err=%v", len(after), err)
	}

	if after[0].BackendTaskID != "task-7" {
		t.Fatalf("task id = %q, want the first receipt's kept", after[0].BackendTaskID)
	}

	if !after[0].ReceiptAt.Equal(firstReceipt) {
		t.Fatalf("receipt time moved: %v -> %v, want the first kept", firstReceipt, after[0].ReceiptAt)
	}
}

func TestRunAttemptFailedIsReclaimableUnknownIsProbeResolvable(t *testing.T) {
	t.Parallel()

	repo, account := newRunAttemptPostgresIntegrationRepo(t)
	ctx := context.Background()
	refused := attemptClaim(account, t.Name()+"-refused")

	// A refused dispatch: definitively failed, then re-claimed under the
	// same identity — one attempt row across both dispatches.
	if _, _, err := repo.ClaimDispatch(ctx, refused); err != nil {
		t.Fatalf("claim refused: %v", err)
	}

	if err := repo.RecordFailed(ctx, refused.AttemptID); err != nil {
		t.Fatalf("record failed: %v", err)
	}

	claimed, existing, err := repo.ClaimDispatch(ctx, refused)
	if err != nil || !claimed || existing == nil || existing.DispatchState != agentos.AttemptDispatching {
		t.Fatalf("re-claim failed: claimed=%v existing=%v err=%v", claimed, existing, err)
	}

	if err := repo.RecordReceipt(ctx, refused.AttemptID, "task-9"); err != nil {
		t.Fatalf("receipt after re-claim: %v", err)
	}

	// An unknown dispatch is probe-resolvable: the receipt a probe found,
	// or the absence a probe confirmed, settles it — never silently.
	unresolved := attemptClaim(account, t.Name()+"-unknown")

	if _, _, err := repo.ClaimDispatch(ctx, unresolved); err != nil {
		t.Fatalf("claim unresolved: %v", err)
	}

	if err := repo.RecordUnknown(ctx, unresolved.AttemptID); err != nil {
		t.Fatalf("record unknown: %v", err)
	}

	if err := repo.RecordFailed(ctx, unresolved.AttemptID); err != nil {
		t.Fatalf("probe-confirmed absence must resolve an unknown attempt: %v", err)
	}

	attempts, err := repo.ListRunAttempts(ctx, unresolved.RunID)
	if err != nil || len(attempts) != 1 || attempts[0].DispatchState != agentos.AttemptFailed {
		t.Fatalf("attempts = %#v (err %v), want the resolved attempt failed", attempts, err)
	}
}

func TestRunAttemptClaimRequiresIdentity(t *testing.T) {
	t.Parallel()

	repo, _ := newRunAttemptPostgresIntegrationRepo(t)

	if _, _, err := repo.ClaimDispatch(context.Background(), nil); err == nil {
		t.Fatal("nil claim: want error")
	}

	if _, _, err := repo.ClaimDispatch(context.Background(), &agentos.RunAttempt{}); !errors.Is(err, errRunAttemptRecordRequired) {
		t.Fatalf("empty claim error = %v, want the identity sentinel", err)
	}
}
