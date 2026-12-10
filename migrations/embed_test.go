package migrations

import (
	"errors"
	"slices"
	"testing"
)

func TestParseModules(t *testing.T) {
	t.Parallel()

	all, err := ParseModules("")
	if err != nil {
		t.Fatalf("ParseModules empty: %v", err)
	}

	if !slices.Equal(all, AllModules()) {
		t.Fatalf("empty modules = %v, want %v", all, AllModules())
	}

	// Canonical ordering places table modules before rls regardless of input order.
	subset, err := ParseModules("rls, conversation, control, control")
	if err != nil {
		t.Fatalf("ParseModules subset: %v", err)
	}

	want := []Module{ModuleControl, ModuleConversation, ModuleRLS}
	if !slices.Equal(subset, want) {
		t.Fatalf("subset = %v, want %v", subset, want)
	}

	if _, err := ParseModules("control,unknown"); !errors.Is(err, ErrUnknownModule) {
		t.Fatalf("unknown module err = %v, want ErrUnknownModule", err)
	}
}

func TestEveryModuleHasEmbeddedUpMigrations(t *testing.T) {
	t.Parallel()

	for _, m := range AllModules() {
		version, err := LatestVersion(m)
		if err != nil {
			t.Fatalf("LatestVersion(%s): %v", m, err)
		}

		if version <= 0 {
			t.Fatalf("LatestVersion(%s) = %d, want > 0", m, version)
		}
	}
}
