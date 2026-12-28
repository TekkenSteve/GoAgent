// Package skill implements GoAgent's Skill Hub control plane:
//   - 4-tier layered skill resolution (global -> account -> project -> user),
//   - deterministic skill_manifest_rev computation for next-turn hot-sync,
//   - immutable content-addressed blob storage via the existing Artifact BlobStore,
//   - .agpkg v1 encrypted/signed bundle import,
//   - OpenFGA relationship synchronization, and
//   - SkillRegistryPort for optional external upstreams (e.g. iflytek/skillhub).
package skill

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/pkg/agpkg"
)

const (
	_maxSummaryBytes = 2048
	_skillBlobPrefix = "skills/blobs/"
)

// BlobObject mirrors internal/adapter/artifact.BlobObject without creating an
// import cycle between usecase and adapter packages.
type BlobObject struct {
	URI       string
	SizeBytes int64
	Digest    string
}

// BlobStore is the narrow content-addressed blob persistence port backed by
// internal/adapter/artifact (Local or S3/MinIO).
type BlobStore interface {
	Put(ctx context.Context, key string, payload []byte) (BlobObject, error)
	Get(ctx context.Context, uri string) ([]byte, error)
}

// Store is the Postgres persistence port implemented by internal/repo/persistent.SkillHubRepo.
type Store interface {
	UpsertSkillPackage(ctx context.Context, pkg *entity.SkillPackage) (entity.SkillPackage, error)
	GetSkillPackageByID(ctx context.Context, skillID string) (entity.SkillPackage, error)
	ListVisibleSkillPackages(ctx context.Context, filter *entity.SkillPackageListFilter) ([]entity.SkillPackage, error)
	InsertSkillVersion(ctx context.Context, ver *entity.SkillVersion) (entity.SkillVersion, bool, error)
	GetSkillVersion(ctx context.Context, skillID, version string) (entity.SkillVersion, error)
	GetSkillVersionByDigest(ctx context.Context, contentSHA256, accountID string) (entity.SkillVersion, error)
	UpsertSkillBinding(ctx context.Context, binding *entity.SkillBinding) (entity.SkillBinding, error)
	RollbackSkillBinding(ctx context.Context, bindingID, accountID string) (entity.SkillBinding, error)
	ListActiveBindingsForTurn(ctx context.Context, accountID, projectID, ownerUserID, targetBackend string) ([]entity.BoundSkillCandidate, error)
}

// UpstreamSkillRegistry is the extension port (SkillRegistryPort) for syncing
// skill bundles from optional external registries such as iflytek/skillhub or
// an external ops console (Directus/NocoBase).
type UpstreamSkillRegistry interface {
	FetchReleaseArchive(ctx context.Context, namespace, slug, version string) ([]byte, error)
}

// Option customizes optional dependencies on Service.
type Option func(*Service)

// WithRelationStore enables automatic OpenFGA tuple sync on skill release creation.
func WithRelationStore(store authz.RelationStore) Option {
	return func(s *Service) {
		s.relations = store
	}
}

// WithAuthorizer enables per-skill OpenFGA read filtering during manifest resolution.
func WithAuthorizer(authorizer agentoscore.Authorizer) Option {
	return func(s *Service) {
		s.authorizer = authorizer
	}
}

// ImportKeyConfig holds optional cryptographic keys and signature policy for
// POST /v1/agentos/catalog/skills/import (.agpkg).
type ImportKeyConfig struct {
	DecryptKey       []byte
	VerifyPublicKey  ed25519.PublicKey
	RequireSignature bool
}

// WithImportKeys configures optional AES-256-GCM decryption and Ed25519 signature
// verification keys for POST /v1/agentos/catalog/skills/import (.agpkg).
func WithImportKeys(cfg ImportKeyConfig) Option {
	return func(s *Service) {
		s.importDecryptKey = cfg.DecryptKey
		s.importVerifyKey = cfg.VerifyPublicKey
		s.requireImportSig = cfg.RequireSignature
	}
}

// WithUpstreamRegistry attaches an optional external registry (e.g. iflytek/skillhub).
func WithUpstreamRegistry(upstream UpstreamSkillRegistry) Option {
	return func(s *Service) {
		s.upstream = upstream
	}
}

// Service orchestrates Skill Hub publishing, .agpkg import, bindings, rollback,
// and next-turn layered manifest resolution.
type Service struct {
	store            Store
	blobs            BlobStore
	relations        authz.RelationStore
	authorizer       agentoscore.Authorizer
	upstream         UpstreamSkillRegistry
	importDecryptKey []byte
	importVerifyKey  ed25519.PublicKey
	requireImportSig bool
}

// NewService constructs the Skill Hub service.
func NewService(store Store, blobs BlobStore, options ...Option) *Service {
	s := &Service{
		store: store,
		blobs: blobs,
	}

	for _, opt := range options {
		if opt != nil {
			opt(s)
		}
	}

	return s
}

// PublishReleaseRequest describes a new immutable skill release.
// Callers supply either TarGzBytes (pre-packaged agentskills directory) or
// SkillMarkdown (quick inline SKILL.md release).
type PublishReleaseRequest struct {
	SkillID             string
	Slug                string
	Name                string
	Description         string
	Scope               entity.SkillScope
	AccountID           string
	ProjectID           string
	OwnerUserID         string
	Source              string
	Version             string
	TarGzBytes          []byte
	SkillMarkdown       string
	InstructionsSummary string
	ManifestJSON        json.RawMessage
	PublishedBy         string
	Encrypted           bool
}

// ReleaseReceipt is returned after publishing or importing a skill version.
type ReleaseReceipt struct {
	Package entity.SkillPackage `json:"package"`
	Version entity.SkillVersion `json:"version"`
	Replay  bool                `json:"replay"`
}

// PublishRelease validates an agentskills release, writes its content-addressed
// tar.gz blob to BlobStore, records the immutable version, and syncs OpenFGA.
func (s *Service) PublishRelease(ctx context.Context, req *PublishReleaseRequest) (ReleaseReceipt, error) {
	if err := validatePublishRequest(req); err != nil {
		return ReleaseReceipt{}, err
	}

	tarGz, files, err := resolveReleasePayload(req)
	if err != nil {
		return ReleaseReceipt{}, err
	}

	digest := agpkg.SHA256Digest(tarGz)

	storedBlob, err := s.blobs.Put(ctx, _skillBlobPrefix+strings.TrimPrefix(digest, "sha256:")+".tar.gz", tarGz)
	if err != nil {
		return ReleaseReceipt{}, fmt.Errorf("store skill blob: %w", err)
	}

	savedPkg, err := s.upsertReleasePackage(ctx, req)
	if err != nil {
		return ReleaseReceipt{}, err
	}

	savedVer, replay, err := s.insertCheckedVersion(ctx, req, &savedPkg, digest, storedBlob.URI, int64(len(tarGz)), files["SKILL.md"])
	if err != nil {
		return ReleaseReceipt{}, err
	}

	if err := s.syncSkillOwnershipTuples(ctx, &savedPkg); err != nil {
		return ReleaseReceipt{}, err
	}

	return ReleaseReceipt{Package: savedPkg, Version: savedVer, Replay: replay}, nil
}

func validatePublishRequest(req *PublishReleaseRequest) error {
	if req == nil || strings.TrimSpace(req.Slug) == "" || strings.TrimSpace(req.Version) == "" {
		return fmt.Errorf("%w: slug and version are required", entity.ErrInvalidSkill)
	}

	return nil
}

func (s *Service) insertCheckedVersion(
	ctx context.Context,
	req *PublishReleaseRequest,
	pkg *entity.SkillPackage,
	digest, blobURI string,
	sizeBytes int64,
	skillMD []byte,
) (ver entity.SkillVersion, replay bool, err error) {
	candidate := buildSkillVersion(req, pkg, digest, blobURI, sizeBytes, skillMD)

	ver, replay, err = s.store.InsertSkillVersion(ctx, &candidate)
	if err != nil {
		return entity.SkillVersion{}, false, err
	}

	if replay && ver.ContentSHA256 != digest {
		return entity.SkillVersion{}, false, fmt.Errorf("%w: %s@%s", entity.ErrSkillVersionConflict, pkg.Slug, ver.Version)
	}

	return ver, replay, nil
}

func (s *Service) upsertReleasePackage(ctx context.Context, req *PublishReleaseRequest) (entity.SkillPackage, error) {
	pkg := entity.SkillPackage{
		SkillID:       resolveSkillID(req),
		Slug:          req.Slug,
		Name:          req.Name,
		Description:   req.Description,
		Scope:         req.Scope,
		AccountID:     req.AccountID,
		ProjectID:     req.ProjectID,
		OwnerUserID:   req.OwnerUserID,
		Source:        req.Source,
		LatestVersion: strings.TrimSpace(req.Version),
		Enabled:       true,
	}

	if err := pkg.Validate(); err != nil {
		return entity.SkillPackage{}, err
	}

	return s.store.UpsertSkillPackage(ctx, &pkg)
}

func buildSkillVersion(
	req *PublishReleaseRequest,
	pkg *entity.SkillPackage,
	digest, blobURI string,
	sizeBytes int64,
	skillMD []byte,
) entity.SkillVersion {
	summary := strings.TrimSpace(req.InstructionsSummary)
	if summary == "" {
		summary = extractSkillSummary(skillMD)
	}

	manifestJSON := req.ManifestJSON
	if strings.TrimSpace(string(manifestJSON)) == "" {
		manifestJSON = json.RawMessage(`{}`)
	}

	version := strings.TrimSpace(req.Version)

	return entity.SkillVersion{
		VersionID:           pkg.SkillID + "@" + version,
		SkillID:             pkg.SkillID,
		Scope:               pkg.Scope,
		AccountID:           pkg.AccountID,
		Version:             version,
		ContentSHA256:       digest,
		BlobURI:             blobURI,
		SizeBytes:           sizeBytes,
		Encrypted:           req.Encrypted,
		InstructionsSummary: summary,
		ManifestJSON:        manifestJSON,
		PublishedBy:         strings.TrimSpace(req.PublishedBy),
	}
}

// ImportAgpkg verifies, optionally decrypts, unpacks, and publishes a .agpkg v1
// archive (from an external ops console, offline bundle, or CI pipeline).
func (s *Service) ImportAgpkg(
	ctx context.Context,
	archive []byte,
	scopeOverride entity.SkillScope,
	accountID, projectID, ownerUserID, publishedBy string,
) (ReleaseReceipt, error) {
	manifest, plainTarGz, files, err := agpkg.Unpack(archive, &agpkg.UnpackOptions{
		DecryptKey:       s.importDecryptKey,
		VerifyPublicKey:  s.importVerifyKey,
		RequireSignature: s.requireImportSig,
	})
	if err != nil {
		return ReleaseReceipt{}, err
	}

	if manifest.Kind != agpkg.KindSkill {
		return ReleaseReceipt{}, fmt.Errorf("%w: expected kind %q, got %q", entity.ErrInvalidSkill, agpkg.KindSkill, manifest.Kind)
	}

	scope := scopeOverride
	if scope == "" {
		scope = entity.SkillScope(strings.TrimSpace(manifest.ScopeHint))
	}

	if scope == "" {
		scope = entity.SkillScopeProject
	}

	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		return ReleaseReceipt{}, err
	}

	author := strings.TrimSpace(publishedBy)
	if author == "" {
		author = manifest.PublishedBy
	}

	return s.PublishRelease(ctx, &PublishReleaseRequest{
		Slug:                manifest.Slug,
		Name:                manifest.Slug,
		Scope:               scope,
		AccountID:           accountID,
		ProjectID:           projectID,
		OwnerUserID:         ownerUserID,
		Source:              entity.SkillSourceOpsHub,
		Version:             manifest.Version,
		TarGzBytes:          plainTarGz,
		InstructionsSummary: extractSkillSummary(files["SKILL.md"]),
		ManifestJSON:        rawManifest,
		PublishedBy:         author,
		Encrypted:           manifest.Encryption.Algorithm == agpkg.EncryptionAES256GCM,
	})
}

// SyncFromUpstream pulls a .agpkg bundle from an optional external registry
// (such as iflytek/skillhub) via UpstreamSkillRegistry and imports it into GoAgent.
func (s *Service) SyncFromUpstream(
	ctx context.Context,
	namespace, slug, version string,
	scope entity.SkillScope,
	accountID, projectID, ownerUserID, actor string,
) (ReleaseReceipt, error) {
	if s.upstream == nil {
		return ReleaseReceipt{}, fmt.Errorf("%w: upstream skill registry is not configured", errors.ErrUnsupported)
	}

	archive, err := s.upstream.FetchReleaseArchive(ctx, namespace, slug, version)
	if err != nil {
		return ReleaseReceipt{}, err
	}

	return s.ImportAgpkg(ctx, archive, scope, accountID, projectID, ownerUserID, actor)
}

// ListPackages returns visible skill packages for the caller's tenant/project/user.
func (s *Service) ListPackages(ctx context.Context, filter *entity.SkillPackageListFilter) ([]entity.SkillPackage, error) {
	return s.store.ListVisibleSkillPackages(ctx, filter)
}

// UpsertBinding binds a skill package to a scope + target_backend (with optional pinned_version).
func (s *Service) UpsertBinding(ctx context.Context, binding *entity.SkillBinding) (entity.SkillBinding, error) {
	if binding == nil {
		return entity.SkillBinding{}, fmt.Errorf("%w: binding is required", entity.ErrInvalidSkill)
	}

	if err := binding.Validate(); err != nil {
		return entity.SkillBinding{}, err
	}

	pkg, err := s.store.GetSkillPackageByID(ctx, binding.SkillID)
	if err != nil {
		return entity.SkillBinding{}, err
	}

	if binding.PinnedVersion != "" {
		if _, err := s.store.GetSkillVersion(ctx, pkg.SkillID, binding.PinnedVersion); err != nil {
			return entity.SkillBinding{}, err
		}
	}

	return s.store.UpsertSkillBinding(ctx, binding)
}

// RollbackBinding atomically flips a binding back to its previous_version so the
// next conversation turn rolls back cleanly without tearing active turns.
func (s *Service) RollbackBinding(ctx context.Context, bindingID, accountID string) (entity.SkillBinding, error) {
	if strings.TrimSpace(bindingID) == "" {
		return entity.SkillBinding{}, fmt.Errorf("%w: binding_id is required", entity.ErrInvalidSkill)
	}

	return s.store.RollbackSkillBinding(ctx, strings.TrimSpace(bindingID), strings.TrimSpace(accountID))
}

// ResolveManifest computes the effective 4-tier merged skill manifest and
// deterministic ManifestRev for a principal + project + target backend.
func (s *Service) ResolveManifest(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	targetBackend string,
) (entity.ResolvedSkillManifest, error) {
	backend := strings.TrimSpace(targetBackend)
	if backend == "" {
		backend = "*"
	}

	candidates, err := s.store.ListActiveBindingsForTurn(ctx, scope.AccountID, scope.ProjectID, principal.EffectiveActor(), backend)
	if err != nil {
		return entity.ResolvedSkillManifest{}, err
	}

	filtered := s.filterAuthorizedCandidates(ctx, principal, scope, candidates)

	return entity.MergeSkillCandidates(backend, filtered), nil
}

// FetchBlob returns the immutable tar.gz bytes for contentSHA256 if visible to accountID.
func (s *Service) FetchBlob(ctx context.Context, accountID, contentSHA256 string) ([]byte, error) {
	digest := strings.TrimSpace(contentSHA256)
	if !strings.HasPrefix(digest, "sha256:") {
		digest = "sha256:" + digest
	}

	ver, err := s.store.GetSkillVersionByDigest(ctx, digest, strings.TrimSpace(accountID))
	if err != nil {
		return nil, err
	}

	return s.blobs.Get(ctx, ver.BlobURI)
}

func (s *Service) filterAuthorizedCandidates(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	candidates []entity.BoundSkillCandidate,
) []entity.BoundSkillCandidate {
	if s.authorizer == nil {
		return candidates
	}

	out := make([]entity.BoundSkillCandidate, 0, len(candidates))

	for i := range candidates {
		cand := candidates[i]

		obj, err := agentoscore.NewObjectRef("skill_package", cand.SkillID, scope)
		if err != nil {
			continue
		}

		if err := s.authorizer.Authorize(ctx, &agentoscore.AuthorizeRequest{
			Principal: principal,
			Action:    "skill:read",
			Object:    obj,
		}); err != nil {
			continue
		}

		out = append(out, cand)
	}

	return out
}

func (s *Service) syncSkillOwnershipTuples(ctx context.Context, pkg *entity.SkillPackage) error {
	if s.relations == nil {
		return nil
	}

	obj := "skill_package:" + pkg.SkillID

	var tuples []authz.Tuple

	switch pkg.Scope {
	case entity.SkillScopeGlobal:
		tuples = append(tuples, authz.Tuple{User: "system:global", Relation: "system", Object: obj})
	case entity.SkillScopeAccount:
		tuples = append(tuples, authz.Tuple{User: "account:" + pkg.AccountID, Relation: "account", Object: obj})
	case entity.SkillScopeProject:
		scope := agentoscore.TenantScope{AccountID: pkg.AccountID, ProjectID: pkg.ProjectID}
		tuples = append(tuples,
			authz.Tuple{User: "account:" + pkg.AccountID, Relation: "account", Object: obj},
			authz.Tuple{User: authz.ProjectObjectID(scope), Relation: "project", Object: obj},
		)
	case entity.SkillScopeUser:
		tuples = append(tuples, authz.Tuple{User: "user:" + pkg.OwnerUserID, Relation: "owner", Object: obj})
	}

	return s.relations.WriteTuples(ctx, tuples, nil)
}

func resolveReleasePayload(req *PublishReleaseRequest) (tarGz []byte, files map[string][]byte, err error) {
	if len(req.TarGzBytes) > 0 {
		extracted, err := agpkg.ExtractTarGz(req.TarGzBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", entity.ErrInvalidSkill, err)
		}

		if _, ok := extracted["SKILL.md"]; !ok {
			return nil, nil, fmt.Errorf("%w: tar.gz release must contain SKILL.md", entity.ErrInvalidSkill)
		}

		return req.TarGzBytes, extracted, nil
	}

	md := strings.TrimSpace(req.SkillMarkdown)
	if md == "" {
		return nil, nil, fmt.Errorf("%w: either tar.gz payload or skill_md is required", entity.ErrInvalidSkill)
	}

	files = map[string][]byte{"SKILL.md": []byte(md)}

	encoded, err := agpkg.EncodeDeterministicTarGz(files)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", entity.ErrInvalidSkill, err)
	}

	return encoded, files, nil
}

func resolveSkillID(req *PublishReleaseRequest) string {
	if id := strings.TrimSpace(req.SkillID); id != "" {
		return id
	}

	slug := strings.TrimSpace(req.Slug)

	switch req.Scope {
	case entity.SkillScopeGlobal:
		return "global:" + slug
	case entity.SkillScopeAccount:
		return "account:" + strings.TrimSpace(req.AccountID) + ":" + slug
	case entity.SkillScopeProject:
		return "project:" + strings.TrimSpace(req.AccountID) + "/" + strings.TrimSpace(req.ProjectID) + ":" + slug
	case entity.SkillScopeUser:
		return "user:" + strings.TrimSpace(req.AccountID) + "/" + strings.TrimSpace(req.OwnerUserID) + ":" + slug
	default:
		return slug
	}
}

func extractSkillSummary(skillMD []byte) string {
	trimmed := strings.TrimSpace(string(skillMD))
	if len(trimmed) <= _maxSummaryBytes {
		return trimmed
	}

	return trimmed[:_maxSummaryBytes]
}
