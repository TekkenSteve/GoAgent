package persistent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	mcppkg "github.com/TekkenSteve/GoAgent/internal/usecase/mcp"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const _pgUniqueViolationCode = "23505"

// MCPProfileRepo persists tenant-scoped MCP Hub profile bindings in Postgres
// (module: catalog) via sqlc-generated queries.
type MCPProfileRepo struct {
	queries *sqlcgen.Queries
}

var _ mcppkg.ProfileStore = (*MCPProfileRepo)(nil)

// NewMCPProfileRepo creates the PostgreSQL repository for mcp_profiles.
func NewMCPProfileRepo(pg *postgres.Postgres) *MCPProfileRepo {
	return &MCPProfileRepo{queries: sqlcgen.New(pg.Pool)}
}

// UpsertMCPProfile inserts or updates an MCP profile within its tenant boundary.
// Attempting to overwrite another tenant's profile_id or reuse a duplicate name
// returns entity.ErrMCPProfileConflict.
func (r *MCPProfileRepo) UpsertMCPProfile(ctx context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error) {
	allowedBytes, err := json.Marshal(profile.AllowedTools)
	if err != nil {
		return entity.MCPProfile{}, fmt.Errorf("marshal allowed_tools: %w", err)
	}

	approvalBytes, err := json.Marshal(profile.ApprovalRequiredTools)
	if err != nil {
		return entity.MCPProfile{}, fmt.Errorf("marshal approval_required_tools: %w", err)
	}

	row, err := r.queries.UpsertMCPProfile(ctx, sqlcgen.UpsertMCPProfileParams{
		ProfileID:             profile.ProfileID,
		AccountID:             profile.AccountID,
		ProjectID:             profile.ProjectID,
		Name:                  profile.Name,
		Description:           profile.Description,
		GatewayKind:           string(profile.GatewayKind),
		GatewayEndpoint:       profile.GatewayEndpoint,
		VirtualKeyRef:         profile.VirtualKeyRef,
		AllowedTools:          allowedBytes,
		ApprovalRequiredTools: approvalBytes,
		Metadata:              profile.Metadata,
		Enabled:               profile.Enabled,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.MCPProfile{}, entity.ErrMCPProfileConflict
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == _pgUniqueViolationCode {
		return entity.MCPProfile{}, fmt.Errorf("%w: %s", entity.ErrMCPProfileConflict, pgErr.ConstraintName)
	}

	if err != nil {
		return entity.MCPProfile{}, fmt.Errorf("upsert mcp profile: %w", err)
	}

	return mcpProfileFromRow(&row)
}

// GetMCPProfile fetches a single MCP profile inside the caller's tenant and project.
func (r *MCPProfileRepo) GetMCPProfile(ctx context.Context, accountID, projectID, profileID string) (entity.MCPProfile, error) {
	row, err := r.queries.GetMCPProfile(ctx, sqlcgen.GetMCPProfileParams{
		AccountID: accountID,
		ProjectID: projectID,
		ProfileID: profileID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.MCPProfile{}, entity.ErrMCPProfileNotFound
	}

	if err != nil {
		return entity.MCPProfile{}, fmt.Errorf("get mcp profile: %w", err)
	}

	return mcpProfileFromRow(&row)
}

// ListMCPProfiles returns every MCP profile matching tenant, project, and enabled filter.
func (r *MCPProfileRepo) ListMCPProfiles(ctx context.Context, filter entity.MCPProfileListFilter) ([]entity.MCPProfile, error) {
	rows, err := r.queries.ListMCPProfiles(ctx, sqlcgen.ListMCPProfilesParams{
		AccountID:   filter.AccountID,
		ProjectID:   filter.ProjectID,
		OnlyEnabled: filter.OnlyEnabled,
	})
	if err != nil {
		return nil, fmt.Errorf("list mcp profiles: %w", err)
	}

	out := make([]entity.MCPProfile, 0, len(rows))
	for i := range rows {
		profile, err := mcpProfileFromRow(&rows[i])
		if err != nil {
			return nil, err
		}

		out = append(out, profile)
	}

	return out, nil
}

// DeleteMCPProfile removes an MCP profile inside the caller's tenant and project.
func (r *MCPProfileRepo) DeleteMCPProfile(ctx context.Context, accountID, projectID, profileID string) error {
	affected, err := r.queries.DeleteMCPProfile(ctx, sqlcgen.DeleteMCPProfileParams{
		AccountID: accountID,
		ProjectID: projectID,
		ProfileID: profileID,
	})
	if err != nil {
		return fmt.Errorf("delete mcp profile: %w", err)
	}

	if affected == 0 {
		return entity.ErrMCPProfileNotFound
	}

	return nil
}

func mcpProfileFromRow(row *sqlcgen.McpProfile) (entity.MCPProfile, error) {
	var allowed []string
	if len(row.AllowedTools) > 0 {
		if err := json.Unmarshal(row.AllowedTools, &allowed); err != nil {
			return entity.MCPProfile{}, fmt.Errorf("decode allowed_tools: %w", err)
		}
	}

	var approval []string
	if len(row.ApprovalRequiredTools) > 0 {
		if err := json.Unmarshal(row.ApprovalRequiredTools, &approval); err != nil {
			return entity.MCPProfile{}, fmt.Errorf("decode approval_required_tools: %w", err)
		}
	}

	profile := entity.MCPProfile{
		ProfileID:             row.ProfileID,
		AccountID:             row.AccountID,
		ProjectID:             row.ProjectID,
		Name:                  row.Name,
		Description:           row.Description,
		GatewayKind:           entity.MCPGatewayKind(row.GatewayKind),
		GatewayEndpoint:       row.GatewayEndpoint,
		VirtualKeyRef:         row.VirtualKeyRef,
		AllowedTools:          allowed,
		ApprovalRequiredTools: approval,
		Metadata:              row.Metadata,
		Enabled:               row.Enabled,
		CreatedAt:             row.CreatedAt,
		UpdatedAt:             row.UpdatedAt,
	}
	profile.Normalize()

	return profile, nil
}
