package skillsync

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
)

func buildTestSkillBlob(t *testing.T, body string) (digest string, raw []byte) {
	t.Helper()

	raw, err := agpkg.EncodeDeterministicTarGz(map[string][]byte{
		"SKILL.md": []byte(body),
	})
	if err != nil {
		t.Fatalf("EncodeDeterministicTarGz: %v", err)
	}

	return agpkg.SHA256Digest(raw), raw
}

func mustSync(t *testing.T, adapter Adapter, manifest *SkillManifest, wantFetched int) *TurnView {
	t.Helper()

	view, err := adapter.Sync(context.Background(), manifest)
	if err != nil {
		t.Fatalf("Sync(%s): %v", manifest.ManifestRev, err)
	}

	if view.Fetched != wantFetched {
		t.Fatalf("Sync(%s) fetched = %d, want %d", manifest.ManifestRev, view.Fetched, wantFetched)
	}

	return view
}

func assertFileContent(t *testing.T, path, want string) {
	t.Helper()

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", path, err)
	}

	if string(got) != want {
		t.Fatalf("file %s = %q, want %q", path, got, want)
	}
}

func TestAtomicSymlinkAdapterNextTurnDeltaSyncAndZeroIOHit(t *testing.T) {
	t.Parallel()

	d1, b1 := buildTestSkillBlob(t, "# triage v1")
	d2, b2 := buildTestSkillBlob(t, "# triage v2")
	dKeep, bKeep := buildTestSkillBlob(t, "# unchanged skill")
	blobs := map[string][]byte{d1: b1, d2: b2, dKeep: bKeep}

	cas, err := NewCASStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatalf("NewCASStore: %v", err)
	}

	activeLink := filepath.Join(t.TempDir(), ".agents", "skills")
	adapter := NewAtomicSymlinkAdapter(cas, BlobFetcherFunc(func(_ context.Context, sha string) ([]byte, error) {
		return blobs[sha], nil
	}), activeLink)

	rev1 := &SkillManifest{
		ManifestRev: agpkg.SHA256Digest([]byte("rev1")),
		Skills: []ResolvedSkill{
			{Slug: "soc-triage", Version: "1.0.0", ContentSHA256: d1, Scope: "global"},
			{Slug: "static-helper", Version: "1.0.0", ContentSHA256: dKeep, Scope: "project"},
		},
	}

	v1 := mustSync(t, adapter, rev1, 2)
	mustSync(t, adapter, rev1, 0)

	rev2 := &SkillManifest{
		ManifestRev: agpkg.SHA256Digest([]byte("rev2")),
		Skills: []ResolvedSkill{
			{Slug: "soc-triage", Version: "1.1.0", ContentSHA256: d2, Scope: "global"},
			{Slug: "static-helper", Version: "1.0.0", ContentSHA256: dKeep, Scope: "project"},
		},
	}

	mustSync(t, adapter, rev2, 1)
	assertFileContent(t, filepath.Join(v1.RootDir, "soc-triage", "SKILL.md"), "# triage v1")
	assertFileContent(t, filepath.Join(activeLink, "soc-triage", "SKILL.md"), "# triage v2")
}

func TestCoWWorkspaceAdapterIsolatesRuntimeEditsBetweenTurns(t *testing.T) {
	t.Parallel()

	d1, b1 := buildTestSkillBlob(t, "# immutable base skill")

	cas, err := NewCASStore(filepath.Join(t.TempDir(), "cas"))
	if err != nil {
		t.Fatalf("NewCASStore: %v", err)
	}

	adapter := NewCoWWorkspaceAdapter(cas, BlobFetcherFunc(func(_ context.Context, _ string) ([]byte, error) {
		return b1, nil
	}), filepath.Join(t.TempDir(), "turns"), nil)

	manifest := &SkillManifest{
		ManifestRev: agpkg.SHA256Digest([]byte("cow-rev1")),
		Skills:      []ResolvedSkill{{Slug: "soc-triage", Version: "1.0.0", ContentSHA256: d1, Scope: "global"}},
	}

	turnA := mustSync(t, adapter, manifest, 1)
	if err := os.WriteFile(filepath.Join(turnA.RootDir, "soc-triage", "SKILL.md"), []byte("# tampered in turn A"), 0o600); err != nil {
		t.Fatalf("mutate turnA skill: %v", err)
	}

	turnB := mustSync(t, adapter, manifest, 0)
	assertFileContent(t, filepath.Join(turnB.RootDir, "soc-triage", "SKILL.md"), "# immutable base skill")

	if err := turnA.Release(); err != nil {
		t.Fatalf("turnA.Release: %v", err)
	}

	if err := turnB.Release(); err != nil {
		t.Fatalf("turnB.Release: %v", err)
	}
}

func TestMemorySnapshotAdapterCachesAndDeltaSyncs(t *testing.T) {
	t.Parallel()

	d1, b1 := buildTestSkillBlob(t, "# prompt v1")
	d2, b2 := buildTestSkillBlob(t, "# prompt v2")
	blobs := map[string][]byte{d1: b1, d2: b2}

	adapter := NewMemorySnapshotAdapter(BlobFetcherFunc(func(_ context.Context, sha string) ([]byte, error) {
		return blobs[sha], nil
	}))

	m1 := &SkillManifest{
		ManifestRev: agpkg.SHA256Digest([]byte("mem-1")),
		Skills:      []ResolvedSkill{{Slug: "triage", Version: "1.0.0", ContentSHA256: d1, Scope: "global"}},
	}

	v1 := mustSync(t, adapter, m1, 1)
	if string(v1.FilesBySlug["triage"]["SKILL.md"]) != "# prompt v1" {
		t.Fatalf("unexpected m1 SKILL.md: %q", v1.FilesBySlug["triage"]["SKILL.md"])
	}

	mustSync(t, adapter, m1, 0)

	m2 := &SkillManifest{
		ManifestRev: agpkg.SHA256Digest([]byte("mem-2")),
		Skills:      []ResolvedSkill{{Slug: "triage", Version: "2.0.0", ContentSHA256: d2, Scope: "user"}},
	}

	v2 := mustSync(t, adapter, m2, 1)
	if string(v2.FilesBySlug["triage"]["SKILL.md"]) != "# prompt v2" {
		t.Fatalf("unexpected m2 SKILL.md: %q", v2.FilesBySlug["triage"]["SKILL.md"])
	}
}
