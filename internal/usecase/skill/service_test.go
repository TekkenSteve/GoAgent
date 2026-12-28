package skill_test

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"testing"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	skillpkg "github.com/TekkenSteve/GoAgent/internal/usecase/skill"
	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
)

type memBlobStore struct {
	data map[string][]byte
}

func newMemBlobStore() *memBlobStore {
	return &memBlobStore{data: make(map[string][]byte)}
}

func (m *memBlobStore) Put(_ context.Context, key string, payload []byte) (skillpkg.BlobObject, error) {
	uri := "mem://" + key

	m.data[uri] = append([]byte(nil), payload...)

	return skillpkg.BlobObject{URI: uri, SizeBytes: int64(len(payload)), Digest: agpkg.SHA256Digest(payload)}, nil
}

func (m *memBlobStore) Get(_ context.Context, uri string) ([]byte, error) {
	raw, ok := m.data[uri]
	if !ok {
		return nil, entity.ErrSkillNotFound
	}

	return raw, nil
}

type memSkillStore struct {
	packages map[string]entity.SkillPackage
	versions map[string]entity.SkillVersion
	bindings map[string]entity.SkillBinding
}

func newMemSkillStore() *memSkillStore {
	return &memSkillStore{
		packages: make(map[string]entity.SkillPackage),
		versions: make(map[string]entity.SkillVersion),
		bindings: make(map[string]entity.SkillBinding),
	}
}

func (m *memSkillStore) UpsertSkillPackage(_ context.Context, pkg *entity.SkillPackage) (entity.SkillPackage, error) {
	m.packages[pkg.SkillID] = *pkg

	return *pkg, nil
}

func (m *memSkillStore) GetSkillPackageByID(_ context.Context, skillID string) (entity.SkillPackage, error) {
	p, ok := m.packages[skillID]
	if !ok {
		return entity.SkillPackage{}, entity.ErrSkillNotFound
	}

	return p, nil
}

func (m *memSkillStore) ListVisibleSkillPackages(_ context.Context, _ *entity.SkillPackageListFilter) ([]entity.SkillPackage, error) {
	out := make([]entity.SkillPackage, 0, len(m.packages))
	for k := range m.packages {
		out = append(out, m.packages[k])
	}

	return out, nil
}

func (m *memSkillStore) InsertSkillVersion(_ context.Context, ver *entity.SkillVersion) (entity.SkillVersion, bool, error) {
	key := ver.SkillID + "@" + ver.Version
	if existing, ok := m.versions[key]; ok {
		return existing, true, nil
	}

	m.versions[key] = *ver

	return *ver, false, nil
}

func (m *memSkillStore) GetSkillVersion(_ context.Context, skillID, version string) (entity.SkillVersion, error) {
	v, ok := m.versions[skillID+"@"+version]
	if !ok {
		return entity.SkillVersion{}, entity.ErrSkillNotFound
	}

	return v, nil
}

func (m *memSkillStore) GetSkillVersionByDigest(_ context.Context, contentSHA256, accountID string) (entity.SkillVersion, error) {
	for k := range m.versions {
		v := m.versions[k]
		if v.ContentSHA256 == contentSHA256 && (v.Scope == entity.SkillScopeGlobal || v.AccountID == accountID) {
			return v, nil
		}
	}

	return entity.SkillVersion{}, entity.ErrSkillNotFound
}

func (m *memSkillStore) UpsertSkillBinding(_ context.Context, binding *entity.SkillBinding) (entity.SkillBinding, error) {
	cp := *binding
	if existing, ok := m.bindings[cp.BindingID]; ok && existing.PinnedVersion != cp.PinnedVersion {
		cp.PreviousVersion = existing.PinnedVersion
	}

	m.bindings[cp.BindingID] = cp

	return cp, nil
}

func (m *memSkillStore) RollbackSkillBinding(_ context.Context, bindingID, _ string) (entity.SkillBinding, error) {
	b, ok := m.bindings[bindingID]
	if !ok || b.PreviousVersion == "" {
		return entity.SkillBinding{}, entity.ErrSkillRollbackUnavailable
	}

	b.PinnedVersion, b.PreviousVersion = b.PreviousVersion, b.PinnedVersion
	m.bindings[bindingID] = b

	return b, nil
}

func (m *memSkillStore) ListActiveBindingsForTurn(_ context.Context, accountID, projectID, ownerUserID, targetBackend string) ([]entity.BoundSkillCandidate, error) {
	var out []entity.BoundSkillCandidate

	for k := range m.bindings {
		b := m.bindings[k]
		if !b.Enabled || (b.TargetBackend != "*" && b.TargetBackend != targetBackend) {
			continue
		}

		if !bindingMatchesCaller(&b, accountID, projectID, ownerUserID) {
			continue
		}

		pkg := m.packages[b.SkillID]

		verName := b.PinnedVersion
		if verName == "" {
			verName = pkg.LatestVersion
		}

		ver := m.versions[pkg.SkillID+"@"+verName]
		out = append(out, entity.BoundSkillCandidate{
			BindingID:           b.BindingID,
			BindingScope:        b.Scope,
			TargetBackend:       b.TargetBackend,
			SkillID:             pkg.SkillID,
			Slug:                pkg.Slug,
			Name:                pkg.Name,
			PackageScope:        pkg.Scope,
			Version:             ver.Version,
			ContentSHA256:       ver.ContentSHA256,
			BlobURI:             ver.BlobURI,
			SizeBytes:           ver.SizeBytes,
			InstructionsSummary: ver.InstructionsSummary,
		})
	}

	return out, nil
}

func bindingMatchesCaller(b *entity.SkillBinding, accountID, projectID, ownerUserID string) bool {
	switch b.Scope {
	case entity.SkillScopeGlobal:
		return true
	case entity.SkillScopeAccount:
		return b.AccountID == accountID
	case entity.SkillScopeProject:
		return b.AccountID == accountID && b.ProjectID == projectID
	case entity.SkillScopeUser:
		return b.AccountID == accountID && b.OwnerUserID == ownerUserID
	default:
		return false
	}
}

type stubRelStore struct {
	tuples []authz.Tuple
}

func (s *stubRelStore) Check(_ context.Context, _ authz.Tuple) (bool, error) { return true, nil }
func (s *stubRelStore) ListObjects(_ context.Context, _, _, _ string) ([]string, error) {
	return nil, nil
}

func (s *stubRelStore) WriteTuples(_ context.Context, writes, _ []authz.Tuple) error {
	s.tuples = append(s.tuples, writes...)

	return nil
}

func setupSkillTestService(t *testing.T) (*skillpkg.Service, ed25519.PrivateKey, []byte) {
	t.Helper()

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	kek := make([]byte, 32)
	if _, err := rand.Read(kek); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}

	svc := skillpkg.NewService(
		newMemSkillStore(),
		newMemBlobStore(),
		skillpkg.WithRelationStore(&stubRelStore{}),
		skillpkg.WithImportKeys(skillpkg.ImportKeyConfig{
			DecryptKey:       kek,
			VerifyPublicKey:  pub,
			RequireSignature: true,
		}),
	)

	return svc, priv, kek
}

func TestSkillServiceImportAgpkgAndRollback(t *testing.T) {
	t.Parallel()

	svc, priv, kek := setupSkillTestService(t)

	arcV1, _, err := agpkg.Pack(map[string][]byte{"SKILL.md": []byte("# global triage v1")}, &agpkg.PackOptions{
		Kind: agpkg.KindSkill, Slug: "soc-triage", Version: "1.0.0", ScopeHint: "global",
		EncryptKey: kek, SignPrivateKey: priv, PublishedBy: "directus-ops",
	})
	if err != nil {
		t.Fatalf("Pack v1: %v", err)
	}

	r1, err := svc.ImportAgpkg(context.Background(), arcV1, entity.SkillScopeGlobal, "", "", "", "directus-ops")
	if err != nil || r1.Replay {
		t.Fatalf("ImportAgpkg v1 = (%+v, %v)", r1, err)
	}

	if _, err := svc.PublishRelease(context.Background(), &skillpkg.PublishReleaseRequest{
		Slug: "soc-triage", Scope: entity.SkillScopeGlobal, Version: "1.1.0", SkillMarkdown: "# global triage v1.1",
	}); err != nil {
		t.Fatalf("PublishRelease v1.1.0: %v", err)
	}

	bind := entity.SkillBinding{
		BindingID: "b-global-triage", Scope: entity.SkillScopeGlobal, TargetBackend: "*",
		SkillID: r1.Package.SkillID, PinnedVersion: "1.0.0", Enabled: true,
	}
	if _, err := svc.UpsertBinding(context.Background(), &bind); err != nil {
		t.Fatalf("UpsertBinding 1.0.0: %v", err)
	}

	bind.PinnedVersion = "1.1.0"
	if _, err := svc.UpsertBinding(context.Background(), &bind); err != nil {
		t.Fatalf("UpsertBinding 1.1.0: %v", err)
	}

	verifyManifestRollbackAndBlob(t, svc)
}

func mustResolveSingleSkill(t *testing.T, svc *skillpkg.Service, principal agentoscore.Principal, scope agentoscore.TenantScope, wantVersion string) entity.ResolvedSkillManifest {
	t.Helper()

	manifest, err := svc.ResolveManifest(context.Background(), principal, scope, "python-soc")
	if err != nil || len(manifest.Skills) != 1 || manifest.Skills[0].Version != wantVersion {
		t.Fatalf("ResolveManifest(%s) = (%+v, %v)", wantVersion, manifest, err)
	}

	return manifest
}

func verifyManifestRollbackAndBlob(t *testing.T, svc *skillpkg.Service) {
	t.Helper()

	alice, err := agentoscore.NewPrincipal("acct-1", "alice", agentoscore.PrincipalSourceJWT)
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}

	scope, err := agentoscore.NewTenantScope("acct-1", "soc")
	if err != nil {
		t.Fatalf("NewTenantScope: %v", err)
	}

	m11 := mustResolveSingleSkill(t, svc, alice, scope, "1.1.0")

	if _, err := svc.RollbackBinding(context.Background(), "b-global-triage", "acct-1"); err != nil {
		t.Fatalf("RollbackBinding: %v", err)
	}

	m10 := mustResolveSingleSkill(t, svc, alice, scope, "1.0.0")
	if m10.ManifestRev == m11.ManifestRev {
		t.Fatal("expected ManifestRev to change after rollback")
	}

	blob, err := svc.FetchBlob(context.Background(), "acct-1", m10.Skills[0].ContentSHA256)
	if err != nil || len(blob) == 0 {
		t.Fatalf("FetchBlob = (%d bytes, %v)", len(blob), err)
	}
}
