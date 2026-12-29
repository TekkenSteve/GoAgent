package agentos_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	agentosroot "github.com/TekkenSteve/GoAgent/agentos"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/stretchr/testify/require"
)

func TestCheckSchemaRefusesARolledBackDatabase(t *testing.T) {
	t.Parallel()

	pgURL := os.Getenv("AGENTOS_TEST_PG_URL")
	if pgURL == "" {
		t.Skip("AGENTOS_TEST_PG_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pg := newSchemaGuardSchema(ctx, t, pgURL, migrations.AllModules())

	// Roll back the control module's recorded version by 1.
	controlTable := migrations.MigrationTable(migrations.ModuleControl)
	controlMinVersion := agentosroot.ModuleMinVersions()[migrations.ModuleControl]
	recordModuleVersion(ctx, t, pg, controlTable, controlMinVersion-1, false)

	status, err := agentosroot.CheckSchema(ctx, pg.Pool)
	require.ErrorIs(t, err, agentosroot.ErrSchemaTooOld,
		"a database behind on control module must be refused, got status %+v", status)
	require.Equal(t, migrations.ModuleControl, status.Module)
	require.Less(t, status.Version, controlMinVersion)

	// Restore version and confirm servable.
	recordModuleVersion(ctx, t, pg, controlTable, controlMinVersion, false)

	status, err = agentosroot.CheckSchema(ctx, pg.Pool)
	require.NoError(t, err, "the same database must be servable once migrated")
	require.Equal(t, controlMinVersion, status.Version)
}

func TestCheckSchemaRefusesADirtyMigration(t *testing.T) {
	t.Parallel()

	pgURL := os.Getenv("AGENTOS_TEST_PG_URL")
	if pgURL == "" {
		t.Skip("AGENTOS_TEST_PG_URL is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pg := newSchemaGuardSchema(ctx, t, pgURL, migrations.AllModules())

	controlTable := migrations.MigrationTable(migrations.ModuleControl)
	if _, err := pg.Pool.Exec(ctx, fmt.Sprintf(`UPDATE %s SET dirty = true`, controlTable)); err != nil {
		t.Fatalf("mark the migration dirty: %v", err)
	}

	status, err := agentosroot.CheckSchema(ctx, pg.Pool)

	require.ErrorIs(t, err, agentosroot.ErrSchemaDirty)
	require.True(t, status.Dirty)
}

func newSchemaGuardSchema(ctx context.Context, t *testing.T, pgURL string, modules []migrations.Module) *postgres.Postgres {
	t.Helper()

	admin, err := postgres.New(pgURL, postgres.MaxPoolSize(2), postgres.ConnAttempts(3), postgres.ConnTimeout(time.Second))
	require.NoError(t, err, "connect to the test database")

	t.Cleanup(admin.Close)

	schemaName := fmt.Sprintf("schema_guard_%d", time.Now().UnixNano())

	if _, err := admin.Pool.Exec(ctx, "CREATE SCHEMA "+schemaName); err != nil {
		t.Fatalf("create schema: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanupCancel()

		if _, err := admin.Pool.Exec(cleanupCtx, "DROP SCHEMA "+schemaName+" CASCADE"); err != nil && !errors.Is(err, context.Canceled) {
			t.Logf("drop schema %s: %v", schemaName, err)
		}
	})

	scopedURL := withSearchPath(pgURL, schemaName)
	require.NoError(t, migrations.Up(scopedURL, modules...), "apply embedded module migrations")

	scoped, err := postgres.New(scopedURL, postgres.MaxPoolSize(2), postgres.ConnAttempts(3), postgres.ConnTimeout(time.Second))
	require.NoError(t, err, "connect to the test schema")

	t.Cleanup(scoped.Close)

	return scoped
}

func recordModuleVersion(ctx context.Context, t *testing.T, pg *postgres.Postgres, table string, version int64, dirty bool) {
	t.Helper()

	if _, err := pg.Pool.Exec(ctx, fmt.Sprintf(`TRUNCATE %s`, table)); err != nil {
		t.Fatalf("clear migration history %s: %v", table, err)
	}

	if _, err := pg.Pool.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (version, dirty) VALUES ($1, $2)`, table), version, dirty); err != nil {
		t.Fatalf("record migration version %d in %s: %v", version, table, err)
	}
}

func withSearchPath(pgURL, schema string) string {
	parsed, err := url.Parse(pgURL)
	if err != nil {
		return pgURL
	}

	query := parsed.Query()
	query.Set("search_path", schema)
	parsed.RawQuery = query.Encode()

	return parsed.String()
}
