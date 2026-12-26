package conversation

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const _rlsTestAppRole = "goagent_app"

func TestRuntimePostgresEnforcesTenantRLSUnderAppRole(t *testing.T) {
	t.Parallel()

	if os.Getenv("AGENTOS_TEST_PG_URL") == "" {
		t.Skip("AGENTOS_TEST_PG_URL is not set")
	}

	appDSN, adminPool := newConversationRLSTestDB(t)

	rt, err := newRuntime(t.Context(), Config{
		PostgresURL:        appDSN,
		MaxConns:           1, // Single physical connection proves zero GUC bleed across tenants.
		PollInterval:       10 * time.Millisecond,
		RunLease:           time.Millisecond,
		LeaseSweepInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("newRuntime(goagent_app): %v", err)
	}

	t.Cleanup(func() { _ = rt.Close() })

	ctx := t.Context()
	alphaRun := seedAlphaActiveRunUnderRLS(t, rt)

	// Cross-tenant snapshot fails closed with ErrThreadNotFound.
	if _, err := rt.GetThreadSnapshot(ctx, agentos.ThreadScope{
		ThreadID:  alphaRun.ThreadID,
		AccountID: "acct-beta",
		ProjectID: "proj-1",
	}); !errors.Is(err, ErrThreadNotFound) {
		t.Fatalf("GetThreadSnapshot(beta on alpha thread) = %v, want ErrThreadNotFound", err)
	}

	// Unmarked raw queries on the same physical pool connection see zero rows
	// across BOTH parent threads AND denormalized child tables (messages/events).
	assertUnmarkedPoolThreadCount(t, rt.pool, 0, "after alpha release")
	assertUnmarkedPoolTableCount(t, rt.pool, "agentos_messages", 0, "after alpha release")
	assertUnmarkedPoolTableCount(t, rt.pool, "agentos_conversation_events", 0, "after alpha release")

	// Sweeper operates under system RLS mode and abandons the expired run.
	abandoned, _, err := rt.sweepOnce(ctx)
	if err != nil || abandoned != 1 {
		t.Fatalf("sweepOnce under goagent_app = (%d, %v), want (1, nil)", abandoned, err)
	}

	// After system sweeper releases its connection, unmarked queries remain closed.
	assertUnmarkedPoolThreadCount(t, rt.pool, 0, "after system sweeper release")
	assertAdminRunStatus(t, adminPool, alphaRun.RunID, agentos.ConversationRunError)
}

func seedAlphaActiveRunUnderRLS(t *testing.T, rt *Runtime) agentos.ConversationRun {
	t.Helper()

	ctx := t.Context()

	alphaRun, err := rt.StartRun(ctx, &agentos.StartConversationRunSpec{
		ThreadID:       "thread-rls-alpha",
		RunID:          "run-rls-alpha-1",
		AccountID:      "acct-alpha",
		ProjectID:      "proj-1",
		UserMessage:    "hello from alpha",
		IdempotencyKey: "idem-alpha-1",
	})
	if err != nil {
		t.Fatalf("StartRun(alpha) under goagent_app: %v", err)
	}

	if _, err := rt.IngestEvent(ctx, &agentos.ExternalConversationEvent{
		ThreadID:       alphaRun.ThreadID,
		RunID:          alphaRun.RunID,
		AccountID:      "acct-alpha",
		ProjectID:      "proj-1",
		SourceEventID:  "src-alpha-start",
		SourceSequence: 1,
		EventType:      agentos.ConversationEventRunStarted,
		OccurredAt:     time.Now().UTC().Add(-time.Minute),
	}); err != nil {
		t.Fatalf("IngestEvent(alpha) under goagent_app: %v", err)
	}

	return alphaRun
}

func assertUnmarkedPoolThreadCount(t *testing.T, pool *pgxpool.Pool, want int, phase string) {
	t.Helper()

	assertUnmarkedPoolTableCount(t, pool, "agentos_threads", want, phase)
}

func assertUnmarkedPoolTableCount(t *testing.T, pool *pgxpool.Pool, table string, want int, phase string) {
	t.Helper()

	var count int
	if err := pool.QueryRow(t.Context(), "SELECT count(*) FROM "+pgx.Identifier{table}.Sanitize()).Scan(&count); err != nil {
		t.Fatalf("unmarked query on %s (%s): %v", table, phase, err)
	}

	if count != want {
		t.Fatalf("unmarked query on %s (%s) saw %d rows, want %d (fail closed)", table, phase, count, want)
	}
}

func assertAdminRunStatus(t *testing.T, adminPool *pgxpool.Pool, runID, want string) {
	t.Helper()

	var status string
	if err := adminPool.QueryRow(t.Context(), "SELECT status FROM agentos_conversation_runs WHERE run_id = $1", runID).Scan(&status); err != nil {
		t.Fatalf("admin read status: %v", err)
	}

	if status != want {
		t.Fatalf("abandoned run status = %q, want %q", status, want)
	}
}

func newConversationRLSTestDB(t *testing.T) (appDSN string, isolatedAdmin *pgxpool.Pool) {
	t.Helper()

	isolatedURL := newConversationTestDB(t)

	pool, err := pgxpool.New(context.Background(), isolatedURL)
	if err != nil {
		t.Fatalf("connect isolated db: %v", err)
	}

	t.Cleanup(pool.Close)

	// Apply the RLS module on top of the conversation module.
	if err := migrations.ApplySQL(t.Context(), migrations.SQLExecFunc(func(ctx context.Context, sql string) error {
		_, execErr := pool.Exec(ctx, sql)

		return execErr
	}), migrations.ModuleRLS); err != nil {
		t.Fatalf("apply rls module: %v", err)
	}

	parsed, err := url.Parse(isolatedURL)
	if err != nil {
		t.Fatalf("parse isolated URL: %v", err)
	}

	roleName := "conv_rls_" + conversationTestDatabaseName(t)
	roleSecret := uuid.NewString()

	if _, err := pool.Exec(t.Context(), fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' IN ROLE %s", pgx.Identifier{roleName}.Sanitize(), roleSecret, _rlsTestAppRole)); err != nil {
		t.Fatalf("create test role %s: %v", roleName, err)
	}

	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), "DROP ROLE IF EXISTS "+pgx.Identifier{roleName}.Sanitize()); err != nil {
			t.Logf("cleanup drop role %s: %v", roleName, err)
		}
	})

	parsed.User = url.UserPassword(roleName, roleSecret)

	return parsed.String(), pool
}
