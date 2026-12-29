package temporal

import (
	"errors"
	"slices"
	"testing"

	"github.com/TekkenSteve/GoAgent/migrations"
)

func TestResolveEmbedConfigValidation(t *testing.T) {
	t.Parallel()

	if _, err := resolveEmbedConfig("", nil); !errors.Is(err, ErrEmbedPostgresURLRequired) {
		t.Fatalf("empty DSN err = %v, want %v", err, ErrEmbedPostgresURLRequired)
	}

	if _, err := resolveEmbedConfig("postgres://user@localhost:5432/db", []EmbedOption{
		WithEmbedModules(migrations.ModuleGovernance),
	}); !errors.Is(err, ErrEmbedControlModuleRequired) {
		t.Fatalf("missing control module err = %v, want %v", err, ErrEmbedControlModuleRequired)
	}

	if _, err := resolveEmbedConfig("postgres://user@localhost:5432/db", []EmbedOption{
		WithEmbedModules(migrations.ModuleControl, migrations.Module("bogus")),
	}); !errors.Is(err, migrations.ErrUnknownModule) {
		t.Fatalf("unknown module err = %v, want %v", err, migrations.ErrUnknownModule)
	}
}

func TestResolveEmbedConfigAppliesFunctionalOptions(t *testing.T) {
	t.Parallel()

	cfg, err := resolveEmbedConfig("postgres://user@localhost:5432/db?search_path=host_embed", []EmbedOption{
		WithEmbedModules(migrations.ModuleControl, migrations.ModuleGovernance, migrations.ModuleRLS),
		WithEmbedAutoMigrate(true),
		WithEmbedTemporal("127.0.0.1:17233", "host-ns"),
		WithEmbedHTTPBackend(HTTPBackendConfig{Name: "soc-agent", Endpoint: "http://127.0.0.1:18090"}),
	})
	if err != nil {
		t.Fatalf("resolveEmbedConfig: %v", err)
	}

	if !cfg.autoMigrate || cfg.TemporalAddress != "127.0.0.1:17233" || cfg.TemporalNamespace != "host-ns" {
		t.Fatalf("unexpected embed config: %+v", cfg)
	}

	if len(cfg.HTTPBackends) != 1 || cfg.HTTPBackends[0].Name != "soc-agent" {
		t.Fatalf("unexpected http backends: %+v", cfg.HTTPBackends)
	}

	if !slices.Equal(cfg.modules, []migrations.Module{migrations.ModuleControl, migrations.ModuleGovernance, migrations.ModuleRLS}) {
		t.Fatalf("unexpected modules: %v", cfg.modules)
	}
}
