// Package migrations embeds GoAgent's per-module PostgreSQL migrations.
//
// Each domain module owns its own migration directory and tracks its schema
// version in its own Postgres version table (schema_migrations_<module>),
// mirroring Django's per-app migration model:
//
//   - control      : runs, attempts, commands, outbox, plans, events, artifacts, audits, catalogs
//   - governance   : processes, ledger, governed actions, worksets, tool idempotency
//   - conversation : threads, conversation runs, messages, outbox, built-in runner metadata
//   - metering     : immutable usage facts, optional prepaid credit accounts & ledger
//   - catalog      : MCP profile bindings and Skill Hub catalog metadata
//   - channel      : IM Center bot instances, group/DM bindings, thread links, and immutable audit log
//   - rls          : fail-closed tenant RLS backstop (applies dynamically to installed tables)
//
// Because tables carry no cross-module foreign keys and no hardcoded public.
// schema qualifiers, host applications (e.g. Kardcraft, AI SOC, Artex) may
// install any subset of modules into any PostgreSQL schema via search_path.
package migrations

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres" // Register postgres driver for golang-migrate.
	"github.com/golang-migrate/migrate/v4/source/iofs"
)

//go:embed control/*.sql governance/*.sql conversation/*.sql metering/*.sql catalog/*.sql channel/*.sql rls/*.sql
var embeddedFS embed.FS

// Module identifies one independently versioned GoAgent database module.
type Module string

const (
	// ModuleControl owns runs, attempts, commands, plans, events, artifacts, and audits.
	ModuleControl Module = "control"
	// ModuleGovernance owns processes, ledger entries, governed actions, worksets, and tool idempotency.
	ModuleGovernance Module = "governance"
	// ModuleConversation owns threads, conversation runs, messages, and reference runner metadata.
	ModuleConversation Module = "conversation"
	// ModuleMetering owns immutable usage facts and optional prepaid billing tables.
	ModuleMetering Module = "metering"
	// ModuleCatalog owns MCP profile bindings and Skill Hub packages/bindings.
	ModuleCatalog Module = "catalog"
	// ModuleChannel owns IM Center bot instances, group/DM bindings, thread links, and immutable audit events.
	ModuleChannel Module = "channel"
	// ModuleRLS enables fail-closed tenant row-level security for installed tables.
	ModuleRLS Module = "rls"
)

var (
	// ErrUnknownModule reports a module name not in AllModules().
	ErrUnknownModule = errors.New("migrations: unknown module")
	// ErrInvalidMigrationName reports a SQL filename without a valid numeric version prefix.
	ErrInvalidMigrationName = errors.New("migrations: invalid migration filename")
)

// AllModules returns every GoAgent schema module in canonical installation order.
func AllModules() []Module {
	return []Module{
		ModuleControl,
		ModuleGovernance,
		ModuleConversation,
		ModuleMetering,
		ModuleCatalog,
		ModuleChannel,
		ModuleRLS,
	}
}

// FS returns the embedded read-only filesystem containing all module SQL files.
func FS() fs.FS {
	return embeddedFS
}

// MigrationTable returns the per-module golang-migrate version table name.
func MigrationTable(m Module) string {
	return "schema_migrations_" + string(m)
}

// ValidateModule returns an error if m is not a recognized module.
func ValidateModule(m Module) error {
	if !slices.Contains(AllModules(), m) {
		return fmt.Errorf("%w: %q", ErrUnknownModule, m)
	}

	return nil
}

// ParseModules parses a comma-separated module list ("all" or empty returns AllModules).
// Output is deduplicated and ordered canonically so rls always runs after table modules.
func ParseModules(raw string) ([]Module, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "all") {
		return AllModules(), nil
	}

	selected := make(map[Module]bool)

	for part := range strings.SplitSeq(trimmed, ",") {
		m := Module(strings.TrimSpace(part))
		if m == "" {
			continue
		}

		if err := ValidateModule(m); err != nil {
			return nil, err
		}

		selected[m] = true
	}

	if len(selected) == 0 {
		return AllModules(), nil
	}

	ordered := make([]Module, 0, len(selected))

	for _, m := range AllModules() {
		if selected[m] {
			ordered = append(ordered, m)
		}
	}

	return ordered, nil
}

// UpFiles returns the sorted .up.sql paths inside embeddedFS for module m.
func UpFiles(m Module) ([]string, error) {
	if err := ValidateModule(m); err != nil {
		return nil, err
	}

	entries, err := fs.ReadDir(embeddedFS, string(m))
	if err != nil {
		return nil, fmt.Errorf("read module %s: %w", m, err)
	}

	var files []string

	for _, entry := range entries {
		if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".up.sql") {
			files = append(files, path.Join(string(m), entry.Name()))
		}
	}

	slices.Sort(files)

	return files, nil
}

// LatestVersion returns the highest numeric migration version for module m.
func LatestVersion(m Module) (int64, error) {
	files, err := UpFiles(m)
	if err != nil {
		return 0, err
	}

	var latest int64

	for _, file := range files {
		prefix, _, ok := strings.Cut(path.Base(file), "_")
		if !ok {
			return 0, fmt.Errorf("%w: %s", ErrInvalidMigrationName, file)
		}

		v, err := strconv.ParseInt(prefix, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: %s: %w", ErrInvalidMigrationName, file, err)
		}

		if v > latest {
			latest = v
		}
	}

	return latest, nil
}

// Up applies every pending up migration for the requested modules in canonical order.
// Passing no modules applies AllModules().
func Up(databaseURL string, modules ...Module) error {
	targets, err := resolveTargets(modules)
	if err != nil {
		return err
	}

	for _, m := range targets {
		if err := runModule(databaseURL, m, true); err != nil {
			return fmt.Errorf("module %s up: %w", m, err)
		}
	}

	return nil
}

// Down rolls back all migrations for the requested modules in reverse canonical order.
// Passing no modules rolls back AllModules().
func Down(databaseURL string, modules ...Module) error {
	targets, err := resolveTargets(modules)
	if err != nil {
		return err
	}

	for i := len(targets) - 1; i >= 0; i-- {
		m := targets[i]
		if err := runModule(databaseURL, m, false); err != nil {
			return fmt.Errorf("module %s down: %w", m, err)
		}
	}

	return nil
}

// SQLExecutor is the minimal execution surface needed by ApplySQL.
type SQLExecutor interface {
	Exec(ctx context.Context, sql string) error
}

// SQLExecFunc adapts a function into a SQLExecutor.
type SQLExecFunc func(ctx context.Context, sql string) error

// Exec implements SQLExecutor.
func (f SQLExecFunc) Exec(ctx context.Context, sql string) error {
	return f(ctx, sql)
}

// ApplySQL executes every embedded .up.sql file for the requested modules using
// exec (useful for throwaway test schemas on a single pooled connection).
func ApplySQL(ctx context.Context, exec SQLExecutor, modules ...Module) error {
	targets, err := resolveTargets(modules)
	if err != nil {
		return err
	}

	for _, m := range targets {
		files, err := UpFiles(m)
		if err != nil {
			return err
		}

		for _, file := range files {
			raw, err := fs.ReadFile(embeddedFS, file)
			if err != nil {
				return fmt.Errorf("read %s: %w", file, err)
			}

			if err := exec.Exec(ctx, string(raw)); err != nil {
				return fmt.Errorf("apply %s: %w", file, err)
			}
		}
	}

	return nil
}

func resolveTargets(modules []Module) ([]Module, error) {
	if len(modules) == 0 {
		return AllModules(), nil
	}

	seen := make(map[Module]bool, len(modules))
	for _, m := range modules {
		if err := ValidateModule(m); err != nil {
			return nil, err
		}

		seen[m] = true
	}

	ordered := make([]Module, 0, len(seen))

	for _, m := range AllModules() {
		if seen[m] {
			ordered = append(ordered, m)
		}
	}

	return ordered, nil
}

func runModule(databaseURL string, m Module, up bool) (retErr error) {
	src, err := iofs.New(embeddedFS, string(m))
	if err != nil {
		return fmt.Errorf("open iofs source: %w", err)
	}

	dsn, err := withModuleMigrationTable(databaseURL, m)
	if err != nil {
		return err
	}

	migrator, err := migrate.NewWithSourceInstance("iofs", src, dsn)
	if err != nil {
		return fmt.Errorf("open migrator: %w", err)
	}

	defer func() {
		sourceErr, dbErr := migrator.Close()
		retErr = errors.Join(retErr, sourceErr, dbErr)
	}()

	if up {
		err = migrator.Up()
	} else {
		err = migrator.Down()
	}

	if err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return err
	}

	return nil
}

func withModuleMigrationTable(rawURL string, m Module) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", fmt.Errorf("parse database url: %w", err)
	}

	query := parsed.Query()
	if query.Get("sslmode") == "" {
		query.Set("sslmode", "disable")
	}

	query.Set("x-migrations-table", MigrationTable(m))
	parsed.RawQuery = query.Encode()

	return parsed.String(), nil
}
