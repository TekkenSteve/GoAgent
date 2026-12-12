//go:build postgres_integration

package persistent

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
)

// The dispatch outbox against a real database: one row per acceptance under
// concurrency, the claim lease keeping two relays off the same row, and the
// settled row dropped — the durable half of the acceptance the router drives.

const runDispatchPostgresIntegrationPrefix = "goagent_dispatch_it"

func newRunDispatchPostgresIntegrationRepo(t *testing.T) (*RunDispatchOutboxRepo, string) {
	t.Helper()

	pgURL := os.Getenv("GOAGENT_POSTGRES_TEST_URL")
	if pgURL == "" {
		t.Fatal("GOAGENT_POSTGRES_TEST_URL is required for postgres_integration tests")
	}

	suffix := postgresIntegrationSuffix(t, runDispatchPostgresIntegrationPrefix)
	isolatedURL, cleanup := createPostgresIntegrationDatabase(
		t,
		pgURL,
		runDispatchPostgresIntegrationPrefix+suffix,
	)
	t.Cleanup(cleanup)

	pg, err := postgres.New(isolatedURL, postgres.MaxPoolSize(8), postgres.ConnAttempts(1), postgres.ConnTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}

	t.Cleanup(pg.Close)

	waitForPostgres(t, pg)
	applyRLSMigrations(t, pg)

	return NewRunDispatchOutboxRepo(pg), "acct-" + suffix
}

func TestRunDispatchEnqueueIsSingleRow(t *testing.T) {
	t.Parallel()

	repo, account := newRunDispatchPostgresIntegrationRepo(t)
	ctx := context.Background()
	spec := dispatchSpec(account, t.Name())

	const writers = 25

	var wg sync.WaitGroup

	start := make(chan struct{})

	for range writers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			_ = repo.Enqueue(ctx, spec)
		}()
	}

	close(start)
	wg.Wait()

	claimed, err := repo.ClaimPending(ctx, 10, time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	if len(claimed) != 1 || claimed[0].RunID != spec.RunID {
		t.Fatalf("claimed = %d rows, want the one acceptance", len(claimed))
	}

	if claimed[0].Spec.RunID != spec.RunID || claimed[0].Spec.AccountID != account {
		t.Fatalf("claimed spec = %#v, want the stored spec back", claimed[0].Spec)
	}
}

func TestRunDispatchClaimLeaseExcludesInFlight(t *testing.T) {
	t.Parallel()

	repo, account := newRunDispatchPostgresIntegrationRepo(t)
	ctx := context.Background()
	spec := dispatchSpec(account, t.Name())

	if err := repo.Enqueue(ctx, spec); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	first, err := repo.ClaimPending(ctx, 10, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim = %d (err %v), want 1", len(first), err)
	}

	second, err := repo.ClaimPending(ctx, 10, time.Minute)
	if err != nil || len(second) != 0 {
		t.Fatalf("second claim inside lease = %d (err %v), want 0", len(second), err)
	}

	if err := repo.Complete(ctx, spec.RunID); err != nil {
		t.Fatalf("complete: %v", err)
	}

	after, err := repo.ClaimPending(ctx, 10, time.Nanosecond)
	if err != nil || len(after) != 0 {
		t.Fatalf("claim after complete = %d (err %v), want 0", len(after), err)
	}
}

func TestRunDispatchDeferParksBehindBackoff(t *testing.T) {
	t.Parallel()

	repo, account := newRunDispatchPostgresIntegrationRepo(t)
	ctx := context.Background()
	spec := dispatchSpec(account, t.Name())

	if err := repo.Enqueue(ctx, spec); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	claimed, err := repo.ClaimPending(ctx, 10, time.Minute)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim = %d (err %v), want 1", len(claimed), err)
	}

	if err := repo.Defer(ctx, spec.RunID, "backend unreachable", 1, 10*time.Minute); err != nil {
		t.Fatalf("defer: %v", err)
	}

	parked, err := repo.ClaimPending(ctx, 10, time.Nanosecond)
	if err != nil || len(parked) != 0 {
		t.Fatalf("claim inside backoff = %d (err %v), want 0", len(parked), err)
	}

	// The row survives the deferral: the acceptance is a promise, and a
	// failing redrive parks it visibly rather than dropping it.
	if err := repo.Complete(ctx, spec.RunID); err != nil {
		t.Fatalf("complete parked row: %v", err)
	}
}

func dispatchSpec(account, runID string) *agentos.RunSpec {
	return &agentos.RunSpec{
		RunID:          runID,
		ThreadID:       "thread-1",
		AccountID:      account,
		ProjectID:      "proj-1",
		Backend:        agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
		IdempotencyKey: "idem-" + runID,
	}
}
