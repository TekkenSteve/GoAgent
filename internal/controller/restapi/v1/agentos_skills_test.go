package v1

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	skillpkg "github.com/TekkenSteve/GoAgent/internal/usecase/skill"
	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/gofiber/fiber/v2"
)

type stubSkillHubService struct {
	manifest entity.ResolvedSkillManifest
	blob     []byte
}

func (s *stubSkillHubService) PublishRelease(_ context.Context, req *skillpkg.PublishReleaseRequest) (skillpkg.ReleaseReceipt, error) {
	return skillpkg.ReleaseReceipt{
		Package: entity.SkillPackage{SkillID: "project:acct-1/soc:" + req.Slug, Slug: req.Slug, Scope: req.Scope, LatestVersion: req.Version, Enabled: true},
		Version: entity.SkillVersion{VersionID: "v1", SkillID: "project:acct-1/soc:" + req.Slug, Scope: req.Scope, Version: req.Version, ContentSHA256: "sha256:abc"},
	}, nil
}

func (s *stubSkillHubService) ImportAgpkg(_ context.Context, _ []byte, scope entity.SkillScope, _, _, _, _ string) (skillpkg.ReleaseReceipt, error) {
	return skillpkg.ReleaseReceipt{
		Package: entity.SkillPackage{SkillID: "project:acct-1/soc:imported", Slug: "imported", Scope: scope, LatestVersion: "1.0.0", Enabled: true},
		Version: entity.SkillVersion{VersionID: "v1", SkillID: "project:acct-1/soc:imported", Scope: scope, Version: "1.0.0", ContentSHA256: "sha256:def"},
	}, nil
}

func (s *stubSkillHubService) ListPackages(_ context.Context, _ *entity.SkillPackageListFilter) ([]entity.SkillPackage, error) {
	return []entity.SkillPackage{{SkillID: "global:triage", Slug: "triage", Scope: entity.SkillScopeGlobal, Enabled: true}}, nil
}

func (s *stubSkillHubService) UpsertBinding(_ context.Context, b *entity.SkillBinding) (entity.SkillBinding, error) {
	return *b, nil
}

func (s *stubSkillHubService) RollbackBinding(_ context.Context, bindingID, _ string) (entity.SkillBinding, error) {
	return entity.SkillBinding{BindingID: bindingID, PinnedVersion: "1.0.0", PreviousVersion: "1.1.0", Enabled: true}, nil
}

func (s *stubSkillHubService) ResolveManifest(_ context.Context, _ agentoscore.Principal, _ agentoscore.TenantScope, _ string) (entity.ResolvedSkillManifest, error) {
	return s.manifest, nil
}

func (s *stubSkillHubService) FetchBlob(_ context.Context, _, _ string) ([]byte, error) {
	return s.blob, nil
}

func newTestSkillApp(t *testing.T, svc SkillHubService, rt agentos.Runtime) *fiber.App {
	t.Helper()

	app := fiber.New()
	withTestPrincipal(t, app)
	NewRoutes(app.Group("/v1"), logger.New("error"), nil, nil, nil, rt, nil, nil, nil, authz.TenantAuthorizer{}, WithSkillHub(svc))

	return app
}

func setupTestSkillManifestApp(t *testing.T) (*fiber.App, *captureRunRuntime, entity.ResolvedSkillManifest) {
	t.Helper()

	tarGz, err := agpkg.EncodeDeterministicTarGz(map[string][]byte{"SKILL.md": []byte("# triage")})
	if err != nil {
		t.Fatalf("EncodeDeterministicTarGz: %v", err)
	}

	manifest := entity.MergeSkillCandidates("python-soc", []entity.BoundSkillCandidate{
		{BindingScope: entity.SkillScopeProject, TargetBackend: "python-soc", SkillID: "s1", Slug: "soc-triage", Name: "SOC Triage", Version: "1.2.0", ContentSHA256: agpkg.SHA256Digest(tarGz)},
	})

	rt := &captureRunRuntime{}
	app := newTestSkillApp(t, &stubSkillHubService{manifest: manifest, blob: tarGz}, rt)

	return app, rt, manifest
}

func TestSkillHubRESTPublishImportAndRunInjection(t *testing.T) {
	t.Parallel()

	app, rt, manifest := setupTestSkillManifestApp(t)

	pubBody := `{"slug":"soc-triage","scope":"project","project_id":"soc","version":"1.2.0","skill_md":"# triage"}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/catalog/skills/releases", pubBody); status != http.StatusCreated {
		t.Fatalf("publish status = %d, want 201", status)
	}

	archiveB64 := base64.StdEncoding.EncodeToString([]byte("dummy-archive"))

	impBody := `{"project_id":"soc","scope":"project","archive_b64":"` + archiveB64 + `"}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/catalog/skills/import", impBody); status != http.StatusCreated {
		t.Fatalf("import status = %d, want 201", status)
	}

	runBody := `{"run_id":"run-skill-1","project_id":"soc","backend":{"kind":"http","name":"python-soc"},"user_message":"triage"}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/runs", runBody); status != http.StatusAccepted {
		t.Fatalf("start run status = %d, want 202", status)
	}

	if rt.lastSpec == nil || rt.lastSpec.Metadata[entity.SkillMetaManifestRev] != manifest.ManifestRev {
		t.Fatalf("expected skill manifest_rev injected into RunSpec, got %+v", rt.lastSpec)
	}
}

func TestSkillHubRESTManifestETag304(t *testing.T) {
	t.Parallel()

	app, _, manifest := setupTestSkillManifestApp(t)

	status, raw := doJSONRequest(t, app, http.MethodGet, "/v1/agentos/catalog/skills/manifest?project_id=soc&backend_name=python-soc", "")
	if status != http.StatusOK {
		t.Fatalf("manifest status = %d, want 200", status)
	}

	var decoded response.AgentOSResolvedSkillManifest
	if err := json.Unmarshal(raw, &decoded); err != nil || decoded.ManifestRev != manifest.ManifestRev {
		t.Fatalf("manifest decode = (%+v, %v)", decoded, err)
	}

	req304 := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v1/agentos/catalog/skills/manifest?project_id=soc&backend_name=python-soc", http.NoBody)
	req304.Header.Set("If-None-Match", manifest.ManifestRev)

	resp304, err := app.Test(req304)
	if err != nil {
		t.Fatalf("304 test: %v", err)
	}

	defer func() { _ = resp304.Body.Close() }()

	if resp304.StatusCode != http.StatusNotModified {
		t.Fatalf("If-None-Match status = %d, want 304", resp304.StatusCode)
	}
}
