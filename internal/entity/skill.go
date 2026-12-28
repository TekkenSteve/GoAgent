package entity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// SkillScope identifies the visibility and override precedence tier of a skill
// package or binding: global (0) < account (1) < project (2) < user (3).
type SkillScope string

const (
	// SkillScopeGlobal is visible read-only to every tenant (e.g. official skills).
	SkillScopeGlobal SkillScope = "global"
	// SkillScopeAccount is shared across one tenant account.
	SkillScopeAccount SkillScope = "account"
	// SkillScopeProject is scoped to one project inside an account.
	SkillScopeProject SkillScope = "project"
	// SkillScopeUser is private to one acting user inside an account.
	SkillScopeUser SkillScope = "user"

	// SkillSourceControlPlane is a release published directly via GoAgent API.
	SkillSourceControlPlane = "control_plane"
	// SkillSourceOpsHub is a release published by an external ops console (Directus/NocoBase).
	SkillSourceOpsHub = "ops_hub"
	// SkillSourceIflytekSkillHub is a release synced from an external iflytek/skillhub upstream.
	SkillSourceIflytekSkillHub = "iflytek_skillhub"
	// SkillSourceGitImport is a release published from a GitOps pipeline.
	SkillSourceGitImport = "git_import"
	// SkillSourceUserUpload is a private skill uploaded by a user.
	SkillSourceUserUpload = "user_upload"

	// Run metadata keys injected when a turn is dispatched with resolved skills.
	SkillMetaManifestRev  = "agentos.skills.manifest_rev"
	SkillMetaManifestJSON = "agentos.skills.manifest_json"

	_scopePrecedenceGlobal  = 1
	_scopePrecedenceAccount = 2
	_scopePrecedenceProject = 3
	_scopePrecedenceUser    = 4
)

var (
	// ErrInvalidSkill reports a malformed skill package, version, or binding.
	ErrInvalidSkill = errors.New("invalid skill specification")
	// ErrSkillNotFound reports a missing or out-of-scope skill package/version/binding.
	ErrSkillNotFound = errors.New("skill not found")
	// ErrSkillVersionConflict reports an attempt to overwrite an immutable version with different content.
	ErrSkillVersionConflict = errors.New("skill version already exists with different content")
	// ErrSkillRollbackUnavailable reports a binding with no previous_version to roll back to.
	ErrSkillRollbackUnavailable = errors.New("skill binding has no previous version to roll back to")
)

// SkillPackageListFilter scopes visible skill package listing queries.
type SkillPackageListFilter struct {
	AccountID   string
	ProjectID   string
	OwnerUserID string
	ScopeFilter string
	OnlyEnabled bool
}

// Precedence returns the numeric layer precedence (global < account < project < user).
func (s SkillScope) Precedence() int {
	switch s {
	case SkillScopeGlobal:
		return _scopePrecedenceGlobal
	case SkillScopeAccount:
		return _scopePrecedenceAccount
	case SkillScopeProject:
		return _scopePrecedenceProject
	case SkillScopeUser:
		return _scopePrecedenceUser
	default:
		return 0
	}
}

type scopeOwnerShape struct {
	account bool
	project bool
	owner   bool
}

// ValidateScopeOwners verifies that scope and owner columns obey the 4-tier invariant.
func ValidateScopeOwners(scope SkillScope, accountID, projectID, ownerUserID string) error {
	got := scopeOwnerShape{
		account: strings.TrimSpace(accountID) != "",
		project: strings.TrimSpace(projectID) != "",
		owner:   strings.TrimSpace(ownerUserID) != "",
	}

	if scope == SkillScopeUser {
		if !got.account || !got.owner {
			return fmt.Errorf("%w: user scope requires account_id and owner_user_id", ErrInvalidSkill)
		}

		return nil
	}

	expected, ok := expectedExactScopeShape(scope)
	if !ok {
		return fmt.Errorf("%w: unsupported scope %q", ErrInvalidSkill, scope)
	}

	if got != expected {
		return fmt.Errorf("%w: owner fields do not match %s scope rules", ErrInvalidSkill, scope)
	}

	return nil
}

func expectedExactScopeShape(scope SkillScope) (scopeOwnerShape, bool) {
	switch scope {
	case SkillScopeGlobal:
		return scopeOwnerShape{}, true
	case SkillScopeAccount:
		return scopeOwnerShape{account: true}, true
	case SkillScopeProject:
		return scopeOwnerShape{account: true, project: true}, true
	case SkillScopeUser:
		return scopeOwnerShape{}, false
	default:
		return scopeOwnerShape{}, false
	}
}

// SkillPackage is the metadata record for one logical skill in a given scope.
type SkillPackage struct {
	SkillID       string          `json:"skill_id"`
	Slug          string          `json:"slug"`
	Name          string          `json:"name"`
	Description   string          `json:"description,omitempty"`
	Scope         SkillScope      `json:"scope"`
	AccountID     string          `json:"account_id,omitempty"`
	ProjectID     string          `json:"project_id,omitempty"`
	OwnerUserID   string          `json:"owner_user_id,omitempty"`
	Source        string          `json:"source"`
	LatestVersion string          `json:"latest_version,omitempty"`
	Enabled       bool            `json:"enabled"`
	Metadata      json.RawMessage `json:"metadata,omitempty"`
	CreatedAt     time.Time       `json:"created_at,omitzero"`
	UpdatedAt     time.Time       `json:"updated_at,omitzero"`
}

// Normalize trims fields and fills defaults.
func (p *SkillPackage) Normalize() {
	p.SkillID = strings.TrimSpace(p.SkillID)
	p.Slug = strings.TrimSpace(p.Slug)
	p.Name = strings.TrimSpace(p.Name)
	p.Description = strings.TrimSpace(p.Description)
	p.AccountID = strings.TrimSpace(p.AccountID)
	p.ProjectID = strings.TrimSpace(p.ProjectID)
	p.OwnerUserID = strings.TrimSpace(p.OwnerUserID)
	p.Source = strings.TrimSpace(p.Source)
	p.LatestVersion = strings.TrimSpace(p.LatestVersion)

	if p.Name == "" {
		p.Name = p.Slug
	}

	if p.Source == "" {
		p.Source = SkillSourceControlPlane
	}

	if strings.TrimSpace(string(p.Metadata)) == "" {
		p.Metadata = json.RawMessage(`{}`)
	}
}

// Validate checks required identity, scope invariants, and JSON metadata.
func (p *SkillPackage) Validate() error {
	p.Normalize()

	if p.SkillID == "" || p.Slug == "" {
		return fmt.Errorf("%w: skill_id and slug are required", ErrInvalidSkill)
	}

	if err := ValidateScopeOwners(p.Scope, p.AccountID, p.ProjectID, p.OwnerUserID); err != nil {
		return err
	}

	switch p.Source {
	case SkillSourceControlPlane, SkillSourceOpsHub, SkillSourceIflytekSkillHub, SkillSourceGitImport, SkillSourceUserUpload:
	default:
		return fmt.Errorf("%w: unsupported source %q", ErrInvalidSkill, p.Source)
	}

	var meta map[string]any
	if err := json.Unmarshal(p.Metadata, &meta); err != nil {
		return fmt.Errorf("%w: metadata must be a JSON object: %w", ErrInvalidSkill, err)
	}

	return nil
}

// SkillVersion is an immutable content-addressed release of a SkillPackage.
type SkillVersion struct {
	VersionID           string          `json:"version_id"`
	SkillID             string          `json:"skill_id"`
	Scope               SkillScope      `json:"scope"`
	AccountID           string          `json:"account_id,omitempty"`
	Version             string          `json:"version"`
	ContentSHA256       string          `json:"content_sha256"`
	BlobURI             string          `json:"blob_uri"`
	SizeBytes           int64           `json:"size_bytes"`
	Encrypted           bool            `json:"encrypted"`
	InstructionsSummary string          `json:"instructions_summary,omitempty"`
	ManifestJSON        json.RawMessage `json:"manifest_json,omitempty"`
	PublishedBy         string          `json:"published_by,omitempty"`
	CreatedAt           time.Time       `json:"created_at,omitzero"`
}

// SkillBinding attaches a SkillPackage (optionally pinned to a version) to a
// scope and target backend ("*" matches all backends).
type SkillBinding struct {
	BindingID       string     `json:"binding_id"`
	Scope           SkillScope `json:"scope"`
	AccountID       string     `json:"account_id,omitempty"`
	ProjectID       string     `json:"project_id,omitempty"`
	OwnerUserID     string     `json:"owner_user_id,omitempty"`
	TargetBackend   string     `json:"target_backend"`
	SkillID         string     `json:"skill_id"`
	PinnedVersion   string     `json:"pinned_version,omitempty"`
	PreviousVersion string     `json:"previous_version,omitempty"`
	Enabled         bool       `json:"enabled"`
	UpdatedAt       time.Time  `json:"updated_at,omitzero"`
}

// Validate checks binding identity, scope invariants, and defaults target_backend to "*".
func (b *SkillBinding) Validate() error {
	b.BindingID = strings.TrimSpace(b.BindingID)
	b.AccountID = strings.TrimSpace(b.AccountID)
	b.ProjectID = strings.TrimSpace(b.ProjectID)
	b.OwnerUserID = strings.TrimSpace(b.OwnerUserID)
	b.TargetBackend = strings.TrimSpace(b.TargetBackend)
	b.SkillID = strings.TrimSpace(b.SkillID)
	b.PinnedVersion = strings.TrimSpace(b.PinnedVersion)
	b.PreviousVersion = strings.TrimSpace(b.PreviousVersion)

	if b.TargetBackend == "" {
		b.TargetBackend = "*"
	}

	if b.BindingID == "" || b.SkillID == "" {
		return fmt.Errorf("%w: binding_id and skill_id are required", ErrInvalidSkill)
	}

	return ValidateScopeOwners(b.Scope, b.AccountID, b.ProjectID, b.OwnerUserID)
}

// BoundSkillCandidate is one raw bound skill row before 4-tier override merging.
type BoundSkillCandidate struct {
	BindingID           string
	BindingScope        SkillScope
	TargetBackend       string
	SkillID             string
	Slug                string
	Name                string
	PackageScope        SkillScope
	Version             string
	ContentSHA256       string
	BlobURI             string
	SizeBytes           int64
	Encrypted           bool
	InstructionsSummary string
}

// ResolvedSkillEntry is one winning skill in a turn's effective manifest.
type ResolvedSkillEntry struct {
	SkillID             string     `json:"skill_id"`
	Slug                string     `json:"slug"`
	Name                string     `json:"name"`
	Version             string     `json:"version"`
	ContentSHA256       string     `json:"content_sha256"`
	Scope               SkillScope `json:"scope"`
	SizeBytes           int64      `json:"size_bytes"`
	BlobPath            string     `json:"blob_path"`
	InstructionsSummary string     `json:"instructions_summary,omitempty"`
}

// ResolvedSkillManifest is the deterministic effective skill snapshot for one turn.
type ResolvedSkillManifest struct {
	ManifestRev   string               `json:"manifest_rev"`
	TargetBackend string               `json:"target_backend"`
	Skills        []ResolvedSkillEntry `json:"skills"`
}

// MergeSkillCandidates applies 4-tier layered precedence (global < account <
// project < user, with exact backend binding beating wildcard "*" inside the
// same tier) and computes a deterministic SHA-256 ManifestRev.
func MergeSkillCandidates(targetBackend string, candidates []BoundSkillCandidate) ResolvedSkillManifest {
	winners := make(map[string]BoundSkillCandidate, len(candidates))

	for i := range candidates {
		cand := candidates[i]
		prev, exists := winners[cand.Slug]

		if !exists || candidateWins(&cand, &prev) {
			winners[cand.Slug] = cand
		}
	}

	entries := make([]ResolvedSkillEntry, 0, len(winners))
	for k := range winners {
		w := winners[k]
		entries = append(entries, ResolvedSkillEntry{
			SkillID:             w.SkillID,
			Slug:                w.Slug,
			Name:                w.Name,
			Version:             w.Version,
			ContentSHA256:       w.ContentSHA256,
			Scope:               w.BindingScope,
			SizeBytes:           w.SizeBytes,
			BlobPath:            "/v1/agentos/catalog/skills/blobs/" + strings.TrimPrefix(w.ContentSHA256, "sha256:"),
			InstructionsSummary: w.InstructionsSummary,
		})
	}

	slices.SortFunc(entries, func(a, b ResolvedSkillEntry) int {
		return strings.Compare(a.Slug, b.Slug)
	})

	return ResolvedSkillManifest{
		ManifestRev:   ComputeSkillManifestRev(entries),
		TargetBackend: strings.TrimSpace(targetBackend),
		Skills:        entries,
	}
}

func candidateWins(cand, prev *BoundSkillCandidate) bool {
	if cand.BindingScope.Precedence() != prev.BindingScope.Precedence() {
		return cand.BindingScope.Precedence() > prev.BindingScope.Precedence()
	}

	// Within the same layer, a backend-specific binding beats a "*" wildcard binding.
	candSpecific := cand.TargetBackend != "*"
	prevSpecific := prev.TargetBackend != "*"

	if candSpecific != prevSpecific {
		return candSpecific
	}

	return cand.PackageScope.Precedence() > prev.PackageScope.Precedence()
}

// ComputeSkillManifestRev hashes the sorted canonical skill descriptors into
// a deterministic "sha256:<hex>" revision used for next-turn ETag hot-sync.
func ComputeSkillManifestRev(entries []ResolvedSkillEntry) string {
	h := sha256.New()

	for i := range entries {
		e := &entries[i]
		_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\n", e.Slug, e.Version, e.ContentSHA256, e.Scope)
	}

	return "sha256:" + hex.EncodeToString(h.Sum(nil))
}

// InjectRunMetadata writes agentos.skills.manifest_rev and agentos.skills.manifest_json
// into metadata so external backends perform O(1) revision checks and delta syncs.
func (m *ResolvedSkillManifest) InjectRunMetadata(metadata map[string]string) (map[string]string, error) {
	if m == nil || len(m.Skills) == 0 {
		return metadata, nil
	}

	encoded, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("marshal skill manifest: %w", err)
	}

	out := make(map[string]string, len(metadata)+2) //nolint:mnd // two standardized agentos.skills.* keys
	maps.Copy(out, metadata)

	out[SkillMetaManifestRev] = m.ManifestRev
	out[SkillMetaManifestJSON] = string(encoded)

	return out, nil
}
