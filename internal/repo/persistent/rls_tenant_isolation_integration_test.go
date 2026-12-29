//go:build postgres_integration

package persistent

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	rlsIntegrationPrefix = "goagent_rls_"
	rlsAppRole           = "goagent_app"
	rlsAppTestPassword   = "goagent-rls-test"
	rlsTenantAlpha       = "tenant-alpha"
	rlsTenantBeta        = "tenant-beta"
	rlsTenantGamma       = "tenant-gamma"
	// rlsPolicyViolationCode is PostgreSQL's `new row violates row-level
	// security policy` (42501), the error a blocked write must surface.
	rlsPolicyViolationCode = "42501"
)

// TestTenantRLSIsolation proves the tenant backstop behaves as designed when
// the application connects as the restricted role created by the RLS
// migration: sessions without tenant state see nothing (fail closed), tenant
// sessions see and write only their own rows, and the system marker used by
// the cross-tenant platform loops is the only way to see every tenant.
func TestTenantRLSIsolation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	admin, appDSN := newRLSIntegrationDB(t)

	seedRLSTenantRow(t, ctx, admin, "thread-alpha", rlsTenantAlpha)
	seedRLSTenantRow(t, ctx, admin, "thread-beta", rlsTenantBeta)

	t.Run("unmarked session sees nothing and cannot write", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		conn := connectRLSApp(t, ctx, appDSN)

		if got := countRLSTenantRows(t, ctx, conn); got != 0 {
			t.Fatalf("session with no tenant state saw %d rows, want 0 (fail closed)", got)
		}

		expectPolicyViolation(t, ctx, conn, "INSERT INTO agentos_threads (thread_id, account_id, project_id) VALUES ('thread-gamma', "+quoteLiteral(rlsTenantGamma)+", 'proj-1')")
	})

	t.Run("tenant session sees and writes only its own rows", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		conn := connectRLSApp(t, ctx, appDSN)
		setRLSConfig(t, ctx, conn, "app.account_id", rlsTenantAlpha)

		if got := countRLSTenantRows(t, ctx, conn); got != 1 {
			t.Fatalf("tenant session saw %d rows, want 1", got)
		}

		tag := execRLS(t, ctx, conn, "UPDATE agentos_threads SET next_sequence = 1 WHERE account_id = "+quoteLiteral(rlsTenantAlpha))
		if tag.RowsAffected() != 1 {
			t.Fatalf("own-tenant UPDATE affected %d rows, want 1", tag.RowsAffected())
		}

		tag = execRLS(t, ctx, conn, "UPDATE agentos_threads SET next_sequence = 2 WHERE account_id = "+quoteLiteral(rlsTenantBeta))
		if tag.RowsAffected() != 0 {
			t.Fatalf("cross-tenant UPDATE affected %d rows, want 0", tag.RowsAffected())
		}

		tag = execRLS(t, ctx, conn, "DELETE FROM agentos_threads WHERE account_id = "+quoteLiteral(rlsTenantBeta))
		if tag.RowsAffected() != 0 {
			t.Fatalf("cross-tenant DELETE affected %d rows, want 0", tag.RowsAffected())
		}

		expectPolicyViolation(t, ctx, conn, "INSERT INTO agentos_threads (thread_id, account_id, project_id) VALUES ('thread-gamma', "+quoteLiteral(rlsTenantGamma)+", 'proj-1')")
	})

	t.Run("system session sees every tenant", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		conn := connectRLSApp(t, ctx, appDSN)
		setRLSConfig(t, ctx, conn, "app.tenant_mode", "system")

		if got := countRLSTenantRows(t, ctx, conn); got != 2 {
			t.Fatalf("system session saw %d rows, want 2", got)
		}
	})

	t.Run("resetting tenant state closes the session again", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		conn := connectRLSApp(t, ctx, appDSN)
		setRLSConfig(t, ctx, conn, "app.account_id", rlsTenantAlpha)
		setRLSConfig(t, ctx, conn, "app.account_id", "")

		if got := countRLSTenantRows(t, ctx, conn); got != 0 {
			t.Fatalf("session after reset saw %d rows, want 0", got)
		}
	})
}

// TestTenantRLSPoolHooks proves internal/pkg/postgres's BeforeAcquire and
// AfterRelease hooks enforce tenant isolation and prevent GUC bleed across
// reused pooled connections (MaxPoolSize(1)) when connected as goagent_app.
func TestTenantRLSPoolHooks(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	admin, appDSN := newRLSIntegrationDB(t)

	seedRLSTenantRow(t, ctx, admin, "thread-alpha", rlsTenantAlpha)
	seedRLSTenantRow(t, ctx, admin, "thread-beta", rlsTenantBeta)

	appPool, err := postgres.New(appDSN, postgres.MaxPoolSize(1), postgres.ConnAttempts(1), postgres.ConnTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("postgres.New(appDSN): %v", err)
	}

	t.Cleanup(appPool.Close)

	assertPoolCount := func(queryCtx context.Context, want int, label string) {
		t.Helper()

		var got int
		if err := appPool.Pool.QueryRow(queryCtx, "SELECT count(*) FROM agentos_threads").Scan(&got); err != nil {
			t.Fatalf("%s: count agentos_threads: %v", label, err)
		}

		if got != want {
			t.Fatalf("%s: saw %d rows, want %d", label, got, want)
		}
	}

	// 1. Unmarked context fails closed.
	assertPoolCount(ctx, 0, "unmarked context")

	_, err = appPool.Pool.Exec(ctx, "INSERT INTO agentos_threads (thread_id, account_id, project_id) VALUES ('thread-gamma', $1, 'proj-1')", rlsTenantGamma)

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != rlsPolicyViolationCode {
		t.Fatalf("unmarked INSERT: want RLS violation (%s), got %v", rlsPolicyViolationCode, err)
	}

	// 2. Tenant context sees only alpha and can mutate only alpha.
	alphaCtx := postgres.WithTenantAccount(ctx, rlsTenantAlpha)
	assertPoolCount(alphaCtx, 1, "tenant alpha context")

	tag, err := appPool.Pool.Exec(alphaCtx, "UPDATE agentos_threads SET next_sequence = 1 WHERE account_id = $1", rlsTenantBeta)
	if err != nil || tag.RowsAffected() != 0 {
		t.Fatalf("alpha cross-tenant UPDATE = (%d, %v), want (0, nil)", tag.RowsAffected(), err)
	}

	// 3. Reusing the single physical connection with an unmarked context stays
	// fail-closed (proves AfterRelease + BeforeAcquire cleared app.account_id).
	assertPoolCount(ctx, 0, "unmarked context after alpha release")

	// 4. Switching to tenant beta sees only beta, and system context sees both.
	assertPoolCount(postgres.WithTenantAccount(ctx, rlsTenantBeta), 1, "tenant beta context")
	assertPoolCount(postgres.WithSystemTenant(ctx), 2, "system context")
	assertPoolCount(ctx, 0, "unmarked context after system release")

	// 5. Shared cluster-wide catalog tables (agentos_capabilities) are readable
	// by authenticated tenants and writable only in system mode.
	sysCtx := postgres.WithSystemTenant(ctx)
	if _, err := appPool.Pool.Exec(sysCtx, `
		INSERT INTO agentos_capabilities (backend_kind, backend_name, capability_name, capability_json, idempotency_key)
		VALUES ('http', 'soc-agent', 'triage', '{}'::jsonb, 'cap-rls-1')`); err != nil {
		t.Fatalf("system INSERT agentos_capabilities: %v", err)
	}

	var capCount int
	if err := appPool.Pool.QueryRow(alphaCtx, "SELECT count(*) FROM agentos_capabilities").Scan(&capCount); err != nil || capCount != 1 {
		t.Fatalf("tenant SELECT agentos_capabilities = (%d, %v), want (1, nil)", capCount, err)
	}

	_, err = appPool.Pool.Exec(alphaCtx, `
		INSERT INTO agentos_capabilities (backend_kind, backend_name, capability_name, capability_json, idempotency_key)
		VALUES ('http', 'soc-agent', 'hijack', '{}'::jsonb, 'cap-rls-2')`)
	if !errors.As(err, &pgErr) || pgErr.Code != rlsPolicyViolationCode {
		t.Fatalf("tenant INSERT agentos_capabilities: want RLS violation (%s), got %v", rlsPolicyViolationCode, err)
	}
}

// newRLSIntegrationDB creates the throwaway database, applies the migration
// chain (including the RLS migration), hands the application role a test
// password, and returns the admin pool plus the restricted-role DSN.
func newRLSIntegrationDB(t *testing.T) (*postgres.Postgres, string) {
	t.Helper()

	pgURL := os.Getenv("GOAGENT_POSTGRES_TEST_URL")
	if pgURL == "" {
		t.Fatal("GOAGENT_POSTGRES_TEST_URL is required for postgres_integration tests")
	}

	dbName := rlsIntegrationPrefix + postgresIntegrationSuffix(t, rlsIntegrationPrefix)
	isolatedURL, cleanup := createPostgresIntegrationDatabase(t, pgURL, dbName)
	t.Cleanup(cleanup)

	admin, err := postgres.New(isolatedURL, postgres.MaxPoolSize(1), postgres.ConnAttempts(1), postgres.ConnTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}

	t.Cleanup(admin.Close)
	waitForPostgres(t, admin)
	applyRLSMigrations(t, admin)

	// Provision a per-test login role that inherits goagent_app (non-superuser,
	// non-bypassrls) so parallel RLS tests never contend on ALTER ROLE goagent_app.
	testRole := dbName
	if _, err := admin.Pool.Exec(t.Context(), fmt.Sprintf("CREATE ROLE %s LOGIN PASSWORD '%s' IN ROLE %s", testRole, rlsAppTestPassword, rlsAppRole)); err != nil {
		t.Fatalf("create test app role %s: %v", testRole, err)
	}

	t.Cleanup(func() {
		_, _ = admin.Pool.Exec(context.Background(), fmt.Sprintf("DROP ROLE IF EXISTS %s", testRole)) //nolint:errcheck // best-effort role cleanup on a throwaway cluster
	})

	appDSN, err := rlsAppDSN(pgURL, dbName, testRole)
	if err != nil {
		t.Fatalf("build app dsn: %v", err)
	}

	return admin, appDSN
}

// applyRLSMigrations applies every embedded module migration in canonical order
// (including rls), so the test sees the exact schema a deployment gets.
func applyRLSMigrations(t *testing.T, admin *postgres.Postgres) {
	t.Helper()

	if err := migrations.ApplySQL(t.Context(), migrations.SQLExecFunc(func(ctx context.Context, sql string) error {
		_, err := admin.Pool.Exec(ctx, sql)

		return err
	}), migrations.AllModules()...); err != nil {
		t.Fatalf("apply all module migrations: %v", err)
	}
}

// rlsAppDSN rewrites the admin DSN to the same database, authenticated as the
// restricted test application role.
func rlsAppDSN(pgURL, dbName, roleName string) (string, error) {
	parsed, err := url.Parse(pgURL)
	if err != nil {
		return "", fmt.Errorf("parse %s: %w", pgURL, err)
	}

	parsed.User = url.UserPassword(roleName, rlsAppTestPassword)
	parsed.Path = "/" + dbName

	return parsed.String(), nil
}

func connectRLSApp(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect as %s: %v", rlsAppRole, err)
	}

	t.Cleanup(func() { _ = conn.Close(context.Background()) })

	return conn
}

func setRLSConfig(t *testing.T, ctx context.Context, conn *pgx.Conn, name, value string) {
	t.Helper()

	if _, err := conn.Exec(ctx, "SELECT set_config($1, $2, false)", name, value); err != nil {
		t.Fatalf("set_config(%s): %v", name, err)
	}
}

// seedRLSTenantRow writes through the owner pool under explicit system RLS mode.
func seedRLSTenantRow(t *testing.T, ctx context.Context, admin *postgres.Postgres, threadID, accountID string) {
	t.Helper()

	if _, err := admin.Pool.Exec(postgres.WithSystemTenant(ctx), "INSERT INTO agentos_threads (thread_id, account_id, project_id) VALUES ($1, $2, 'proj-1')", threadID, accountID); err != nil {
		t.Fatalf("seed thread %s for %s: %v", threadID, accountID, err)
	}
}

func countRLSTenantRows(t *testing.T, ctx context.Context, conn *pgx.Conn) int {
	t.Helper()

	var count int
	if err := conn.QueryRow(ctx, "SELECT count(*) FROM agentos_threads").Scan(&count); err != nil {
		t.Fatalf("count agentos_threads: %v", err)
	}

	return count
}

func execRLS(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string) pgconn.CommandTag {
	t.Helper()

	tag, err := conn.Exec(ctx, sql)
	if err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}

	return tag
}

// expectPolicyViolation asserts the statement is rejected by the row-level
// security policy itself (SQLSTATE 42501), not by any other failure.
func expectPolicyViolation(t *testing.T, ctx context.Context, conn *pgx.Conn, sql string) {
	t.Helper()

	_, err := conn.Exec(ctx, sql)

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != rlsPolicyViolationCode {
		t.Fatalf("exec %q: want row-level security violation (%s), got %v", sql, rlsPolicyViolationCode, err)
	}
}

func quoteLiteral(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}
