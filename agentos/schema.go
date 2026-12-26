// Package agentos is the embedding contract of the AgentOS control plane: what
// a host process must have in place before it may serve.
//
// Each GoAgent domain module owns its own migration directory and Postgres
// version table (schema_migrations_<module>). Hosts embedding a subset of
// modules (e.g. control + conversation, or control + governance) call
// CheckModules so unrelated modules never block startup. CheckSchema verifies
// the full default module set.
package agentos

import (
	"context"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/jackc/pgx/v5"
)

// MinSchemaVersion is the baseline version shared by the initial per-module
// schemas. Per-module minimum versions are declared in ModuleMinVersions and
// verified against migrations/<module>/*.up.sql by unit tests.
const (
	MinSchemaVersion         int64 = 20261209000001
	_catalogMinVersion       int64 = 20261225000001
	_channelMinVersion       int64 = 20261225000002
	_childTenantRLSMigration int64 = 20261227000001
)

// ModuleMinVersions returns the minimum schema version each GoAgent database
// module requires. Adding a migration to one module only raises that module's
// entry, leaving unrelated modules untouched.
func ModuleMinVersions() map[migrations.Module]int64 {
	return map[migrations.Module]int64{
		migrations.ModuleControl:      _childTenantRLSMigration,
		migrations.ModuleGovernance:   MinSchemaVersion,
		migrations.ModuleConversation: _childTenantRLSMigration,
		migrations.ModuleMetering:     MinSchemaVersion,
		migrations.ModuleCatalog:      _catalogMinVersion,
		migrations.ModuleChannel:      _channelMinVersion,
		migrations.ModuleRLS:          _childTenantRLSMigration,
	}
}

var (
	// ErrSchemaTooOld reports a database migrated to an older version than
	// this library requires.
	ErrSchemaTooOld = errors.New("agentos: database schema is older than this library requires")
	// ErrSchemaDirty reports a database whose last migration failed, leaving
	// the schema half-applied.
	ErrSchemaDirty = errors.New("agentos: database schema is dirty")
	// ErrSchemaMissing reports a database that has never been migrated.
	ErrSchemaMissing = errors.New("agentos: database has no migration history")
)

// SchemaQuerier is the database handle CheckSchema needs: one row, two columns.
// It is satisfied by *pgxpool.Pool, *pgx.Conn and pgx.Tx, so a host passes
// whatever handle it already holds.
type SchemaQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// SchemaStatus is what a database module reports about itself.
type SchemaStatus struct {
	// Module names which per-module version table was checked.
	Module migrations.Module
	// Version is the migration the module is at.
	Version int64
	// Dirty reports a migration that failed partway.
	Dirty bool
}

// CheckSchema reports whether every default GoAgent module is migrated to at
// least its required version. Hosts running only a subset of modules should
// call CheckModules instead.
func CheckSchema(ctx context.Context, db SchemaQuerier) (SchemaStatus, error) {
	statuses, err := CheckModules(ctx, db, migrations.AllModules()...)
	if err != nil {
		if len(statuses) > 0 {
			return statuses[len(statuses)-1], err
		}

		return SchemaStatus{}, err
	}

	if len(statuses) == 0 {
		return SchemaStatus{}, nil
	}

	return statuses[0], nil
}

// CheckModules checks each named module independently against its own
// schema_migrations_<module> table. Passing no modules checks AllModules().
func CheckModules(ctx context.Context, db SchemaQuerier, modules ...migrations.Module) ([]SchemaStatus, error) {
	if len(modules) == 0 {
		modules = migrations.AllModules()
	}

	statuses := make([]SchemaStatus, 0, len(modules))

	for _, m := range modules {
		status, err := CheckModuleSchema(ctx, db, m)
		statuses = append(statuses, status)

		if err != nil {
			return statuses, err
		}
	}

	return statuses, nil
}

// CheckModuleSchema verifies one GoAgent database module against its own
// schema_migrations_<module> history table.
func CheckModuleSchema(ctx context.Context, db SchemaQuerier, module migrations.Module) (SchemaStatus, error) {
	if err := migrations.ValidateModule(module); err != nil {
		return SchemaStatus{Module: module}, err
	}

	minVersion := ModuleMinVersions()[module]
	table := migrations.MigrationTable(module)
	status := SchemaStatus{Module: module}

	query := fmt.Sprintf(`SELECT version, dirty FROM %s`, table)

	err := db.QueryRow(ctx, query).Scan(&status.Version, &status.Dirty)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return status, fmt.Errorf("%w: module %s: run the migrations (see cmd/agentos-migrate)", ErrSchemaMissing, module)
		}

		return status, fmt.Errorf("%w: module %s: read %s: %w", ErrSchemaMissing, module, table, err)
	}

	if status.Dirty {
		return status, fmt.Errorf(
			"%w: module %s version %d did not complete; fix it forward or down before serving (%v)",
			ErrSchemaDirty, module, status.Version, status,
		)
	}

	if status.Version < minVersion {
		return status, fmt.Errorf(
			"%w: module %s is at %d, this library needs %d or newer; run the migrations (see cmd/agentos-migrate)",
			ErrSchemaTooOld, module, status.Version, minVersion,
		)
	}

	return status, nil
}
