//go:build postgres_integration

package persistent

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
)

// The run command store against a real database: one accept per stated
// intent under concurrency, the guarded transitions refusing what they must,
// and the partial idempotency index keeping unkeyed intents distinct — the
// durable half of the control protocol the router drives.

const runCommandPostgresIntegrationPrefix = "goagent_command_it"

func newRunCommandPostgresIntegrationRepo(t *testing.T) (*RunCommandRepo, string) {
	t.Helper()

	pgURL := os.Getenv("GOAGENT_POSTGRES_TEST_URL")
	if pgURL == "" {
		t.Fatal("GOAGENT_POSTGRES_TEST_URL is required for postgres_integration tests")
	}

	suffix := postgresIntegrationSuffix(t, runCommandPostgresIntegrationPrefix)
	isolatedURL, cleanup := createPostgresIntegrationDatabase(
		t,
		pgURL,
		runCommandPostgresIntegrationPrefix+suffix,
	)
	t.Cleanup(cleanup)

	pg, err := postgres.New(isolatedURL, postgres.MaxPoolSize(8), postgres.ConnAttempts(1), postgres.ConnTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}

	t.Cleanup(pg.Close)

	waitForPostgres(t, pg)

	// The whole chain, exactly what a deployment applies — the commands
	// table, its guarded transitions, and its RLS policy are the migration's,
	// not a test-side imitation.
	applyRLSMigrations(t, pg)

	return NewRunCommandRepo(pg), "acct-" + suffix
}

func commandAccept(account, runID, key string) *agentos.RunCommand {
	return &agentos.RunCommand{
		CommandID:      agentos.CommandIDForRun(runID, key),
		RunID:          runID,
		AccountID:      account,
		ProjectID:      "proj-1",
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: key,
		ActorID:        "actor-1",
	}
}

func TestRunCommandAcceptIsSingleWriter(t *testing.T) {
	t.Parallel()

	repo, account := newRunCommandPostgresIntegrationRepo(t)
	ctx := context.Background()
	intent := commandAccept(account, t.Name(), "cancel-1")

	const writers = 25

	var (
		wg       sync.WaitGroup
		createds = make(chan bool, writers)
		failures = make(chan error, writers)
	)

	start := make(chan struct{})

	for range writers {
		wg.Add(1)

		go func() {
			defer wg.Done()

			<-start

			created, _, err := repo.Accept(ctx, intent)
			createds <- created

			if err != nil {
				failures <- err
			}
		}()
	}

	close(start)
	wg.Wait()
	close(createds)
	close(failures)

	for err := range failures {
		t.Fatalf("concurrent accept: %v", err)
	}

	winners := 0

	for created := range createds {
		if created {
			winners++
		}
	}

	if winners != 1 {
		t.Fatalf("accepts won = %d, want exactly 1", winners)
	}

	commands, err := repo.ListRunCommands(ctx, intent.RunID)
	if err != nil {
		t.Fatalf("list commands: %v", err)
	}

	if len(commands) != 1 || commands[0].State != agentos.CommandAccepted {
		t.Fatalf("commands = %#v, want one accepted row", commands)
	}
}

func TestRunCommandUnkeyedIntentsStayDistinct(t *testing.T) {
	t.Parallel()

	repo, account := newRunCommandPostgresIntegrationRepo(t)
	ctx := context.Background()

	// Unkeyed requests are distinct intents: the router gives each a fresh
	// unique identity, the partial index keeps them out of the idempotency
	// claim, and each accept creates its own command.
	first, _, err := repo.Accept(ctx, commandAccept(account, t.Name(), ""))
	if err != nil || !first {
		t.Fatalf("first unkeyed accept: created=%v err=%v", first, err)
	}

	distinct := commandAccept(account, t.Name(), "")
	distinct.CommandID = t.Name() + ":cmd:second"

	second, _, err := repo.Accept(ctx, distinct)
	if err != nil || !second {
		t.Fatalf("second unkeyed accept: created=%v err=%v", second, err)
	}

	commands, err := repo.ListRunCommands(ctx, t.Name())
	if err != nil {
		t.Fatalf("list commands: %v", err)
	}

	if len(commands) != 2 {
		t.Fatalf("commands = %d, want 2 distinct intents", len(commands))
	}
}

func TestRunCommandGuardedTransitions(t *testing.T) {
	t.Parallel()

	repo, account := newRunCommandPostgresIntegrationRepo(t)
	ctx := context.Background()
	intent := commandAccept(account, t.Name(), "pause-1")

	if created, _, err := repo.Accept(ctx, intent); err != nil || !created {
		t.Fatalf("accept: created=%v err=%v", created, err)
	}

	// Effect observation waits for delivery.
	if err := repo.MarkEffectObserved(ctx, intent.CommandID); err == nil {
		t.Fatal("effect observed on accepted command: want refused")
	}

	if err := repo.MarkDelivered(ctx, intent.CommandID); err != nil {
		t.Fatalf("mark delivered: %v", err)
	}

	// Late refusals are refused; a duplicate delivery is the same fact twice.
	if err := repo.MarkUnsupported(ctx, intent.CommandID, "late"); err == nil {
		t.Fatal("unsupported after delivery: want refused")
	}

	if err := repo.MarkDelivered(ctx, intent.CommandID); err != nil {
		t.Fatalf("duplicate delivery: %v", err)
	}

	// Observation settles, keeps the first settle time, and ends the story.
	delivered, err := repo.ListRunCommandsInState(ctx, intent.RunID, agentos.CommandDelivered)
	if err != nil || len(delivered) != 1 {
		t.Fatalf("delivered commands = %d (err %v), want 1", len(delivered), err)
	}

	if err := repo.MarkEffectObserved(ctx, intent.CommandID); err != nil {
		t.Fatalf("effect observed after delivery: %v", err)
	}

	firstSettle, err := repo.GetRunCommand(ctx, intent.CommandID)
	if err != nil {
		t.Fatalf("get command: %v", err)
	}

	if err := repo.MarkEffectObserved(ctx, intent.CommandID); err != nil {
		t.Fatalf("duplicate observation: %v", err)
	}

	again, err := repo.GetRunCommand(ctx, intent.CommandID)
	if err != nil {
		t.Fatalf("get command again: %v", err)
	}

	if !again.SettledAt.Equal(firstSettle.SettledAt) {
		t.Fatalf("settle time moved: %v -> %v, want the first kept", firstSettle.SettledAt, again.SettledAt)
	}

	if err := repo.MarkFailed(ctx, intent.CommandID, "late"); err == nil {
		t.Fatal("failed after observation: want refused")
	}
}
