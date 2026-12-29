package v1

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/middleware"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	skillpkg "github.com/TekkenSteve/GoAgent/internal/usecase/skill"
	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
	"github.com/gofiber/fiber/v2"
)

// SkillHubService manages Skill Hub publishing, .agpkg imports, 4-tier bindings,
// rollback, next-turn manifest resolution, and content-addressed blob downloads.
type SkillHubService interface {
	PublishRelease(ctx context.Context, req *skillpkg.PublishReleaseRequest) (skillpkg.ReleaseReceipt, error)
	ImportAgpkg(ctx context.Context, archive []byte, scopeOverride entity.SkillScope, accountID, projectID, ownerUserID, publishedBy string) (skillpkg.ReleaseReceipt, error)
	ListPackages(ctx context.Context, filter *entity.SkillPackageListFilter) ([]entity.SkillPackage, error)
	UpsertBinding(ctx context.Context, binding *entity.SkillBinding) (entity.SkillBinding, error)
	RollbackBinding(ctx context.Context, bindingID, accountID string) (entity.SkillBinding, error)
	ResolveManifest(ctx context.Context, principal agentoscore.Principal, scope agentoscore.TenantScope, targetBackend string) (entity.ResolvedSkillManifest, error)
	FetchBlob(ctx context.Context, accountID, contentSHA256 string) ([]byte, error)
}

// @Summary     Publish a skill release
// @Description Publishes an immutable agentskills/v1 release (tar.gz or inline SKILL.md) into the Skill Hub content-addressed store.
// @ID          agentos-publish-skill-release
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSPublishSkillRelease true "Skill release payload"
// @Success     201 {object} response.AgentOSSkillReleaseReceipt
// @Success     200 {object} response.AgentOSSkillReleaseReceipt
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/releases [post]
func (r *V1) publishAgentOSSkillRelease(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	var req request.AgentOSPublishSkillRelease
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid skill release payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	principal, scope, ok := r.authorizeSkillWrite(ctx, req.ProjectID, entity.SkillScope(req.Scope))
	if !ok {
		return nil
	}

	var tarGz []byte

	if strings.TrimSpace(req.TarGzB64) != "" {
		decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(req.TarGzB64))
		if err != nil {
			return errorResponse(ctx, http.StatusBadRequest, "invalid base64 tar_gz_b64")
		}

		tarGz = decoded
	}

	accountID, projectID, ownerUserID := ownersForSkillScope(entity.SkillScope(req.Scope), principal, scope)

	receipt, err := r.skillHub.PublishRelease(ctx.UserContext(), &skillpkg.PublishReleaseRequest{
		SkillID:             req.SkillID,
		Slug:                req.Slug,
		Name:                req.Name,
		Description:         req.Description,
		Scope:               entity.SkillScope(req.Scope),
		AccountID:           accountID,
		ProjectID:           projectID,
		OwnerUserID:         ownerUserID,
		Source:              req.Source,
		Version:             req.Version,
		TarGzBytes:          tarGz,
		SkillMarkdown:       req.SkillMD,
		InstructionsSummary: req.InstructionsSummary,
		ManifestJSON:        req.ManifestJSON,
		PublishedBy:         principal.EffectiveActor(),
	})
	if err != nil {
		return skillHubError(ctx, err)
	}

	status := http.StatusCreated
	if receipt.Replay {
		status = http.StatusOK
	}

	return ctx.Status(status).JSON(skillReleaseReceiptToResponse(&receipt))
}

// @Summary     Import a signed/encrypted .agpkg skill archive
// @Description Verifies Ed25519 signature, decrypts AES-256-GCM envelope when encrypted, validates SKILL.md, and imports into the Skill Hub CAS.
// @ID          agentos-import-skill-agpkg
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSImportAgpkg true "Base64-encoded .agpkg archive"
// @Success     201 {object} response.AgentOSSkillReleaseReceipt
// @Success     200 {object} response.AgentOSSkillReleaseReceipt
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/import [post]
func (r *V1) importAgentOSSkillAgpkg(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	var req request.AgentOSImportAgpkg
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid agpkg import payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	targetScope := entity.SkillScope(strings.TrimSpace(req.Scope))
	if targetScope == "" {
		targetScope = entity.SkillScopeProject
	}

	principal, scope, ok := r.authorizeSkillWrite(ctx, req.ProjectID, targetScope)
	if !ok {
		return nil
	}

	archiveBytes, err := base64.StdEncoding.DecodeString(strings.TrimSpace(req.ArchiveB64))
	if err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid base64 archive_b64")
	}

	accountID, projectID, ownerUserID := ownersForSkillScope(targetScope, principal, scope)

	receipt, err := r.skillHub.ImportAgpkg(ctx.UserContext(), archiveBytes, targetScope, accountID, projectID, ownerUserID, principal.EffectiveActor())
	if err != nil {
		return skillHubError(ctx, err)
	}

	status := http.StatusCreated
	if receipt.Replay {
		status = http.StatusOK
	}

	return ctx.Status(status).JSON(skillReleaseReceiptToResponse(&receipt))
}

// @Summary     List visible skill packages
// @Description Lists skill packages visible to the caller across global, account, project, and user scopes.
// @ID          agentos-list-skill-packages
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Param       scope query string false "Optional scope filter (global|account|project|user)"
// @Param       only_enabled query bool false "Filter to enabled packages only"
// @Success     200 {array} response.AgentOSSkillPackage
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills [get]
func (r *V1) listAgentOSSkillPackages(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	principal, scope, ok := r.tenantObjectFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionProcessRead, "project", ctx.Query("project_id"))
	if !ok {
		return nil
	}

	onlyEnabled := strings.EqualFold(strings.TrimSpace(ctx.Query("only_enabled")), "true")
	scopeFilter := strings.TrimSpace(ctx.Query("scope"))

	packages, err := r.skillHub.ListPackages(ctx.UserContext(), &entity.SkillPackageListFilter{
		AccountID:   scope.AccountID,
		ProjectID:   scope.ProjectID,
		OwnerUserID: principal.EffectiveActor(),
		ScopeFilter: scopeFilter,
		OnlyEnabled: onlyEnabled,
	})
	if err != nil {
		return skillHubError(ctx, err)
	}

	out := make([]response.AgentOSSkillPackage, 0, len(packages))
	for i := range packages {
		out = append(out, skillPackageToResponse(&packages[i]))
	}

	return ctx.Status(http.StatusOK).JSON(out)
}

// @Summary     Create or update a skill binding
// @Description Binds a skill package (latest or pinned version) to a scope and target backend. Updates advance skill_manifest_rev for the next turn.
// @ID          agentos-upsert-skill-binding
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSUpsertSkillBinding true "Skill binding payload"
// @Success     200 {object} response.AgentOSSkillBinding
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/bindings [put]
func (r *V1) upsertAgentOSSkillBinding(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	var req request.AgentOSUpsertSkillBinding
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid skill binding payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	bindingScope := entity.SkillScope(req.Scope)

	principal, scope, ok := r.authorizeSkillWrite(ctx, req.ProjectID, bindingScope)
	if !ok {
		return nil
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	accountID, projectID, ownerUserID := ownersForSkillScope(bindingScope, principal, scope)

	binding := entity.SkillBinding{
		BindingID:     req.BindingID,
		Scope:         bindingScope,
		AccountID:     accountID,
		ProjectID:     projectID,
		OwnerUserID:   ownerUserID,
		TargetBackend: req.TargetBackend,
		SkillID:       req.SkillID,
		PinnedVersion: req.PinnedVersion,
		Enabled:       enabled,
	}

	saved, err := r.skillHub.UpsertBinding(ctx.UserContext(), &binding)
	if err != nil {
		return skillHubError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(skillBindingToResponse(&saved))
}

// @Summary     Roll back a skill binding to its previous version
// @Description Atomically flips pinned_version back to previous_version so the next conversation turn rolls back cleanly.
// @ID          agentos-rollback-skill-binding
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       binding_id path string true "Skill Binding ID"
// @Param       request body request.AgentOSRollbackSkillBinding true "Project context"
// @Success     200 {object} response.AgentOSSkillBinding
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/bindings/{binding_id}/rollback [post]
func (r *V1) rollbackAgentOSSkillBinding(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	var req request.AgentOSRollbackSkillBinding
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid rollback payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	scope, ok := r.tenantFromRequest(ctx, req.ProjectID, agentoscore.ActionProcessWrite, "project")
	if !ok {
		return nil
	}

	binding, err := r.skillHub.RollbackBinding(ctx.UserContext(), ctx.Params("binding_id"), scope.AccountID)
	if err != nil {
		return skillHubError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(skillBindingToResponse(&binding))
}

// @Summary     Resolve effective 4-tier skill manifest for a backend turn
// @Description Merges global -> account -> project -> user bindings and returns a deterministic skill_manifest_rev. Supports If-None-Match for zero-overhead 304 checks.
// @ID          agentos-resolve-skill-manifest
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Param       backend_name query string false "Target backend name (defaults to *)"
// @Success     200 {object} response.AgentOSResolvedSkillManifest
// @Success     304
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/manifest [get]
func (r *V1) resolveAgentOSSkillManifest(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	principal, scope, ok := r.tenantObjectFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionRunRead, "project", ctx.Query("project_id"))
	if !ok {
		return nil
	}

	manifest, err := r.skillHub.ResolveManifest(ctx.UserContext(), principal, scope, ctx.Query("backend_name"))
	if err != nil {
		return skillHubError(ctx, err)
	}

	ctx.Set("ETag", manifest.ManifestRev)

	if strings.TrimSpace(ctx.Get("If-None-Match")) == manifest.ManifestRev {
		return ctx.SendStatus(http.StatusNotModified)
	}

	return ctx.Status(http.StatusOK).JSON(resolvedSkillManifestToResponse(&manifest))
}

// @Summary     Download an immutable content-addressed skill blob
// @Description Fetches raw tar.gz bytes by SHA-256 digest for backend CAS delta synchronization.
// @ID          agentos-download-skill-blob
// @Tags        agentos
// @Produce     application/gzip
// @Param       sha256 path string true "Content SHA-256 hex digest"
// @Success     200
// @Failure     401 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/catalog/skills/blobs/{sha256} [get]
func (r *V1) downloadAgentOSSkillBlob(ctx *fiber.Ctx) error {
	if r.skillHub == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos skill hub is not configured")
	}

	principal, ok := middleware.PrincipalFromCtx(ctx)
	if !ok {
		return errorResponse(ctx, http.StatusUnauthorized, "authentication required")
	}

	digest := strings.TrimSpace(ctx.Params("sha256"))

	raw, err := r.skillHub.FetchBlob(ctx.UserContext(), principal.AccountID, digest)
	if err != nil {
		return skillHubError(ctx, err)
	}

	ctx.Set("Content-Type", "application/gzip")
	ctx.Set("Cache-Control", "public, max-age=31536000, immutable")
	ctx.Set("ETag", "sha256:"+strings.TrimPrefix(digest, "sha256:"))

	return ctx.Status(http.StatusOK).Send(raw)
}

func (r *V1) authorizeSkillWrite(ctx *fiber.Ctx, projectID string, targetScope entity.SkillScope) (agentoscore.Principal, agentoscore.TenantScope, bool) {
	switch targetScope {
	case entity.SkillScopeGlobal:
		return r.tenantObjectFromRequest(ctx, projectID, "system:write", "system", "global")
	case entity.SkillScopeAccount:
		principal, ok := middleware.PrincipalFromCtx(ctx)
		if !ok {
			writeError(ctx, http.StatusUnauthorized, "authentication required")

			return agentoscore.Principal{}, agentoscore.TenantScope{}, false
		}

		return r.tenantObjectFromRequest(ctx, projectID, "account:write", "account", principal.AccountID)
	case entity.SkillScopeProject, entity.SkillScopeUser:
		return r.tenantObjectFromRequest(ctx, projectID, agentoscore.ActionProcessWrite, "project", projectID)
	default:
		writeError(ctx, http.StatusBadRequest, "unsupported skill scope (expected global, account, project, or user)")

		return agentoscore.Principal{}, agentoscore.TenantScope{}, false
	}
}

func ownersForSkillScope(scope entity.SkillScope, principal agentoscore.Principal, tenant agentoscore.TenantScope) (accountID, projectID, ownerUserID string) {
	switch scope {
	case entity.SkillScopeGlobal:
		return "", "", ""
	case entity.SkillScopeAccount:
		return tenant.AccountID, "", ""
	case entity.SkillScopeProject:
		return tenant.AccountID, tenant.ProjectID, ""
	case entity.SkillScopeUser:
		return tenant.AccountID, tenant.ProjectID, principal.EffectiveActor()
	default:
		return "", "", ""
	}
}

func skillReleaseReceiptToResponse(r *skillpkg.ReleaseReceipt) response.AgentOSSkillReleaseReceipt {
	return response.AgentOSSkillReleaseReceipt{
		Package: skillPackageToResponse(&r.Package),
		Version: response.AgentOSSkillVersion{
			VersionID:           r.Version.VersionID,
			SkillID:             r.Version.SkillID,
			Scope:               string(r.Version.Scope),
			Version:             r.Version.Version,
			ContentSHA256:       r.Version.ContentSHA256,
			SizeBytes:           r.Version.SizeBytes,
			Encrypted:           r.Version.Encrypted,
			InstructionsSummary: r.Version.InstructionsSummary,
			ManifestJSON:        r.Version.ManifestJSON,
			PublishedBy:         r.Version.PublishedBy,
			CreatedAt:           r.Version.CreatedAt,
		},
		Replay: r.Replay,
	}
}

func skillPackageToResponse(p *entity.SkillPackage) response.AgentOSSkillPackage {
	return response.AgentOSSkillPackage{
		SkillID:       p.SkillID,
		Slug:          p.Slug,
		Name:          p.Name,
		Description:   p.Description,
		Scope:         string(p.Scope),
		AccountID:     p.AccountID,
		ProjectID:     p.ProjectID,
		OwnerUserID:   p.OwnerUserID,
		Source:        p.Source,
		LatestVersion: p.LatestVersion,
		Enabled:       p.Enabled,
		Metadata:      p.Metadata,
		CreatedAt:     p.CreatedAt,
		UpdatedAt:     p.UpdatedAt,
	}
}

func skillBindingToResponse(b *entity.SkillBinding) response.AgentOSSkillBinding {
	return response.AgentOSSkillBinding{
		BindingID:       b.BindingID,
		Scope:           string(b.Scope),
		AccountID:       b.AccountID,
		ProjectID:       b.ProjectID,
		OwnerUserID:     b.OwnerUserID,
		TargetBackend:   b.TargetBackend,
		SkillID:         b.SkillID,
		PinnedVersion:   b.PinnedVersion,
		PreviousVersion: b.PreviousVersion,
		Enabled:         b.Enabled,
		UpdatedAt:       b.UpdatedAt,
	}
}

func resolvedSkillManifestToResponse(m *entity.ResolvedSkillManifest) response.AgentOSResolvedSkillManifest {
	skills := make([]response.AgentOSResolvedSkill, 0, len(m.Skills))
	for i := range m.Skills {
		s := &m.Skills[i]
		skills = append(skills, response.AgentOSResolvedSkill{
			SkillID:             s.SkillID,
			Slug:                s.Slug,
			Name:                s.Name,
			Version:             s.Version,
			ContentSHA256:       s.ContentSHA256,
			Scope:               string(s.Scope),
			SizeBytes:           s.SizeBytes,
			BlobPath:            s.BlobPath,
			InstructionsSummary: s.InstructionsSummary,
		})
	}

	return response.AgentOSResolvedSkillManifest{
		ManifestRev:   m.ManifestRev,
		TargetBackend: m.TargetBackend,
		Skills:        skills,
	}
}

func skillHubError(ctx *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, entity.ErrInvalidSkill),
		errors.Is(err, agpkg.ErrInvalidPackage),
		errors.Is(err, agpkg.ErrInvalidSignature),
		errors.Is(err, agpkg.ErrDecryptionFailed),
		errors.Is(err, agpkg.ErrDigestMismatch):
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	case errors.Is(err, entity.ErrSkillNotFound):
		return errorResponse(ctx, http.StatusNotFound, err.Error())
	case errors.Is(err, entity.ErrSkillVersionConflict), errors.Is(err, entity.ErrSkillRollbackUnavailable):
		return errorResponse(ctx, http.StatusConflict, err.Error())
	case errors.Is(err, agentoscore.ErrForbidden):
		return errorResponse(ctx, http.StatusForbidden, "forbidden")
	default:
		return errorResponse(ctx, http.StatusInternalServerError, "skill hub operation failed")
	}
}
