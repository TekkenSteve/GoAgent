package persistent

import (
	"context"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	skillpkg "github.com/TekkenSteve/GoAgent/internal/usecase/skill"
	"github.com/jackc/pgx/v5"
)

// SkillHubRepo persists Skill Hub packages, immutable versions, and bindings in
// Postgres (module: catalog) via sqlc-generated queries.
type SkillHubRepo struct {
	queries *sqlcgen.Queries
}

var _ skillpkg.Store = (*SkillHubRepo)(nil)

// NewSkillHubRepo creates the PostgreSQL repository for Skill Hub tables.
func NewSkillHubRepo(pg *postgres.Postgres) *SkillHubRepo {
	return &SkillHubRepo{queries: sqlcgen.New(pg.Pool)}
}

// UpsertSkillPackage inserts or updates a skill package scoped by (scope, owners, slug).
func (r *SkillHubRepo) UpsertSkillPackage(ctx context.Context, pkg *entity.SkillPackage) (entity.SkillPackage, error) {
	row, err := r.queries.UpsertSkillPackage(ctx, sqlcgen.UpsertSkillPackageParams{
		SkillID:       pkg.SkillID,
		Slug:          pkg.Slug,
		Name:          pkg.Name,
		Description:   pkg.Description,
		Scope:         string(pkg.Scope),
		AccountID:     pkg.AccountID,
		ProjectID:     pkg.ProjectID,
		OwnerUserID:   pkg.OwnerUserID,
		Source:        pkg.Source,
		LatestVersion: pkg.LatestVersion,
		Enabled:       pkg.Enabled,
		Metadata:      pkg.Metadata,
	})
	if err != nil {
		return entity.SkillPackage{}, fmt.Errorf("upsert skill package: %w", err)
	}

	return skillPackageFromRow(&row), nil
}

// GetSkillPackageByID fetches one skill package by primary ID.
func (r *SkillHubRepo) GetSkillPackageByID(ctx context.Context, skillID string) (entity.SkillPackage, error) {
	row, err := r.queries.GetSkillPackageByID(ctx, skillID)
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.SkillPackage{}, entity.ErrSkillNotFound
	}

	if err != nil {
		return entity.SkillPackage{}, fmt.Errorf("get skill package: %w", err)
	}

	return skillPackageFromRow(&row), nil
}

// ListVisibleSkillPackages returns skill packages visible to the caller across all 4 tiers.
func (r *SkillHubRepo) ListVisibleSkillPackages(ctx context.Context, filter *entity.SkillPackageListFilter) ([]entity.SkillPackage, error) {
	rows, err := r.queries.ListVisibleSkillPackages(ctx, sqlcgen.ListVisibleSkillPackagesParams{
		OnlyEnabled: filter.OnlyEnabled,
		AccountID:   filter.AccountID,
		ProjectID:   filter.ProjectID,
		OwnerUserID: filter.OwnerUserID,
		ScopeFilter: filter.ScopeFilter,
	})
	if err != nil {
		return nil, fmt.Errorf("list visible skill packages: %w", err)
	}

	out := make([]entity.SkillPackage, 0, len(rows))
	for i := range rows {
		out = append(out, skillPackageFromRow(&rows[i]))
	}

	return out, nil
}

// InsertSkillVersion appends an immutable version or returns the existing row on replay.
func (r *SkillHubRepo) InsertSkillVersion(ctx context.Context, ver *entity.SkillVersion) (stored entity.SkillVersion, replay bool, err error) {
	row, err := r.queries.InsertSkillVersion(ctx, sqlcgen.InsertSkillVersionParams{
		VersionID:           ver.VersionID,
		SkillID:             ver.SkillID,
		Scope:               string(ver.Scope),
		AccountID:           ver.AccountID,
		Version:             ver.Version,
		ContentSha256:       ver.ContentSHA256,
		BlobUri:             ver.BlobURI,
		SizeBytes:           ver.SizeBytes,
		Encrypted:           ver.Encrypted,
		InstructionsSummary: ver.InstructionsSummary,
		ManifestJson:        ver.ManifestJSON,
		PublishedBy:         ver.PublishedBy,
	})

	replay = errors.Is(err, pgx.ErrNoRows)
	if replay {
		row, err = r.queries.GetSkillVersion(ctx, sqlcgen.GetSkillVersionParams{
			SkillID: ver.SkillID,
			Version: ver.Version,
		})
	}

	if err != nil {
		return entity.SkillVersion{}, false, fmt.Errorf("insert skill version: %w", err)
	}

	return skillVersionFromRow(&row), replay, nil
}

// GetSkillVersion loads one immutable skill version.
func (r *SkillHubRepo) GetSkillVersion(ctx context.Context, skillID, version string) (entity.SkillVersion, error) {
	row, err := r.queries.GetSkillVersion(ctx, sqlcgen.GetSkillVersionParams{
		SkillID: skillID,
		Version: version,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.SkillVersion{}, entity.ErrSkillNotFound
	}

	if err != nil {
		return entity.SkillVersion{}, fmt.Errorf("get skill version: %w", err)
	}

	return skillVersionFromRow(&row), nil
}

// GetSkillVersionByDigest resolves a content-addressed blob URI visible to accountID.
func (r *SkillHubRepo) GetSkillVersionByDigest(ctx context.Context, contentSHA256, accountID string) (entity.SkillVersion, error) {
	row, err := r.queries.GetSkillVersionByDigest(ctx, sqlcgen.GetSkillVersionByDigestParams{
		ContentSha256: contentSHA256,
		AccountID:     accountID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.SkillVersion{}, entity.ErrSkillNotFound
	}

	if err != nil {
		return entity.SkillVersion{}, fmt.Errorf("get skill version by digest: %w", err)
	}

	return skillVersionFromRow(&row), nil
}

// UpsertSkillBinding writes or updates a skill binding and tracks previous_version for rollback.
func (r *SkillHubRepo) UpsertSkillBinding(ctx context.Context, binding *entity.SkillBinding) (entity.SkillBinding, error) {
	row, err := r.queries.UpsertSkillBinding(ctx, sqlcgen.UpsertSkillBindingParams{
		BindingID:       binding.BindingID,
		Scope:           string(binding.Scope),
		AccountID:       binding.AccountID,
		ProjectID:       binding.ProjectID,
		OwnerUserID:     binding.OwnerUserID,
		TargetBackend:   binding.TargetBackend,
		SkillID:         binding.SkillID,
		PinnedVersion:   binding.PinnedVersion,
		PreviousVersion: binding.PreviousVersion,
		Enabled:         binding.Enabled,
	})
	if err != nil {
		return entity.SkillBinding{}, fmt.Errorf("upsert skill binding: %w", err)
	}

	return skillBindingFromRow(&row), nil
}

// RollbackSkillBinding swaps pinned_version back to previous_version atomically.
func (r *SkillHubRepo) RollbackSkillBinding(ctx context.Context, bindingID, accountID string) (entity.SkillBinding, error) {
	row, err := r.queries.RollbackSkillBinding(ctx, sqlcgen.RollbackSkillBindingParams{
		BindingID: bindingID,
		AccountID: accountID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.SkillBinding{}, entity.ErrSkillRollbackUnavailable
	}

	if err != nil {
		return entity.SkillBinding{}, fmt.Errorf("rollback skill binding: %w", err)
	}

	return skillBindingFromRow(&row), nil
}

// ListActiveBindingsForTurn returns all enabled bound skill candidates across the 4 tiers.
func (r *SkillHubRepo) ListActiveBindingsForTurn(ctx context.Context, accountID, projectID, ownerUserID, targetBackend string) ([]entity.BoundSkillCandidate, error) {
	rows, err := r.queries.ListActiveBindingsForTurn(ctx, sqlcgen.ListActiveBindingsForTurnParams{
		TargetBackend: targetBackend,
		AccountID:     accountID,
		ProjectID:     projectID,
		OwnerUserID:   ownerUserID,
	})
	if err != nil {
		return nil, fmt.Errorf("list active bindings for turn: %w", err)
	}

	out := make([]entity.BoundSkillCandidate, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		out = append(out, entity.BoundSkillCandidate{
			BindingID:           row.BindingID,
			BindingScope:        entity.SkillScope(row.BindingScope),
			TargetBackend:       row.TargetBackend,
			SkillID:             row.SkillID,
			Slug:                row.Slug,
			Name:                row.Name,
			PackageScope:        entity.SkillScope(row.PackageScope),
			Version:             row.ResolvedVersion,
			ContentSHA256:       row.ContentSha256,
			BlobURI:             row.BlobUri,
			SizeBytes:           row.SizeBytes,
			Encrypted:           row.Encrypted,
			InstructionsSummary: row.InstructionsSummary,
		})
	}

	return out, nil
}

func skillPackageFromRow(row *sqlcgen.SkillPackage) entity.SkillPackage {
	return entity.SkillPackage{
		SkillID:       row.SkillID,
		Slug:          row.Slug,
		Name:          row.Name,
		Description:   row.Description,
		Scope:         entity.SkillScope(row.Scope),
		AccountID:     row.AccountID,
		ProjectID:     row.ProjectID,
		OwnerUserID:   row.OwnerUserID,
		Source:        row.Source,
		LatestVersion: row.LatestVersion,
		Enabled:       row.Enabled,
		Metadata:      row.Metadata,
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
	}
}

func skillVersionFromRow(row *sqlcgen.SkillVersion) entity.SkillVersion {
	return entity.SkillVersion{
		VersionID:           row.VersionID,
		SkillID:             row.SkillID,
		Scope:               entity.SkillScope(row.Scope),
		AccountID:           row.AccountID,
		Version:             row.Version,
		ContentSHA256:       row.ContentSha256,
		BlobURI:             row.BlobUri,
		SizeBytes:           row.SizeBytes,
		Encrypted:           row.Encrypted,
		InstructionsSummary: row.InstructionsSummary,
		ManifestJSON:        row.ManifestJson,
		PublishedBy:         row.PublishedBy,
		CreatedAt:           row.CreatedAt,
	}
}

func skillBindingFromRow(row *sqlcgen.SkillBinding) entity.SkillBinding {
	return entity.SkillBinding{
		BindingID:       row.BindingID,
		Scope:           entity.SkillScope(row.Scope),
		AccountID:       row.AccountID,
		ProjectID:       row.ProjectID,
		OwnerUserID:     row.OwnerUserID,
		TargetBackend:   row.TargetBackend,
		SkillID:         row.SkillID,
		PinnedVersion:   row.PinnedVersion,
		PreviousVersion: row.PreviousVersion,
		Enabled:         row.Enabled,
		UpdatedAt:       row.UpdatedAt,
	}
}
