package agentos_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	agentos "github.com/TekkenSteve/GoAgent/agentos"
	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// Every module's stated minimum schema version must match the newest .up.sql in
// its own migrations/<module>/ directory, so adding a migration without raising
// the module's required version fails here rather than in production.
func TestMinSchemaVersionMatchesNewestMigration(t *testing.T) {
	t.Parallel()

	versions := agentos.ModuleMinVersions()

	for _, module := range migrations.AllModules() {
		newest, err := migrations.LatestVersion(module)
		require.NoError(t, err, "module %s", module)
		require.NotZero(t, newest, "no migrations found for module %s", module)
		require.Equal(t, newest, versions[module],
			"ModuleMinVersions[%s] must match newest migration in migrations/%s/", module, module)
	}
}

func TestCheckSchemaRefusesOlderSchema(t *testing.T) {
	t.Parallel()

	controlMin := agentos.ModuleMinVersions()[migrations.ModuleControl]
	db := &stubSchemaQuerier{status: agentos.SchemaStatus{Version: controlMin - 1}}

	status, err := agentos.CheckSchema(t.Context(), db)

	require.ErrorIs(t, err, agentos.ErrSchemaTooOld)
	require.Equal(t, controlMin-1, status.Version)
	require.Contains(t, err.Error(), strconv.FormatInt(controlMin, 10))
	require.Contains(t, err.Error(), "run the migrations")
}

func TestCheckSchemaRefusesDirtySchema(t *testing.T) {
	t.Parallel()

	db := &stubSchemaQuerier{status: agentos.SchemaStatus{Version: agentos.MinSchemaVersion, Dirty: true}}

	status, err := agentos.CheckSchema(t.Context(), db)

	require.ErrorIs(t, err, agentos.ErrSchemaDirty)
	require.True(t, status.Dirty)
}

func TestCheckSchemaRefusesMissingHistory(t *testing.T) {
	t.Parallel()

	db := &stubSchemaQuerier{err: pgx.ErrNoRows}

	_, err := agentos.CheckSchema(t.Context(), db)

	require.ErrorIs(t, err, agentos.ErrSchemaMissing)
	require.Contains(t, err.Error(), "run the migrations")
}

func TestCheckModulesChecksOnlyRequestedModules(t *testing.T) {
	t.Parallel()

	versions := agentos.ModuleMinVersions()
	db := &perTableStubQuerier{
		tables: map[string]agentos.SchemaStatus{
			migrations.MigrationTable(migrations.ModuleControl):      {Version: versions[migrations.ModuleControl]},
			migrations.MigrationTable(migrations.ModuleConversation): {Version: versions[migrations.ModuleConversation]},
			// Metering and governance are intentionally absent.
		},
	}

	statuses, err := agentos.CheckModules(t.Context(), db, migrations.ModuleControl, migrations.ModuleConversation)
	require.NoError(t, err)
	require.Len(t, statuses, 2)

	// Full CheckSchema still fails because metering/governance/rls are missing.
	_, err = agentos.CheckSchema(t.Context(), db)
	require.ErrorIs(t, err, agentos.ErrSchemaMissing)
}

func TestCheckSchemaAcceptsCurrentAndNewer(t *testing.T) {
	t.Parallel()

	versions := agentos.ModuleMinVersions()

	var highest int64
	for _, v := range versions {
		if v > highest {
			highest = v
		}
	}

	for _, version := range []int64{highest, highest + 1} {
		db := &stubSchemaQuerier{status: agentos.SchemaStatus{Version: version}}

		status, err := agentos.CheckSchema(t.Context(), db)
		require.NoError(t, err, "version %d must be servable", version)
		require.Equal(t, version, status.Version)
	}
}

var (
	errStubScanArity   = errors.New("unexpected scan arity")
	errStubVersionDest = errors.New("unexpected version destination")
	errStubDirtyDest   = errors.New("unexpected dirty destination")
)

type stubSchemaQuerier struct {
	status agentos.SchemaStatus
	err    error
}

func (s *stubSchemaQuerier) QueryRow(_ context.Context, _ string, _ ...any) pgx.Row {
	return stubSchemaRow{status: s.status, err: s.err}
}

type perTableStubQuerier struct {
	tables map[string]agentos.SchemaStatus
}

func (q *perTableStubQuerier) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	for tbl, st := range q.tables {
		if strings.Contains(sql, tbl) {
			return stubSchemaRow{status: st}
		}
	}

	return stubSchemaRow{err: pgx.ErrNoRows}
}

type stubSchemaRow struct {
	status agentos.SchemaStatus
	err    error
}

func (r stubSchemaRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}

	if len(dest) != 2 {
		return errStubScanArity
	}

	version, ok := dest[0].(*int64)
	if !ok {
		return errStubVersionDest
	}

	dirty, ok := dest[1].(*bool)
	if !ok {
		return errStubDirtyDest
	}

	*version = r.status.Version
	*dirty = r.status.Dirty

	return nil
}
