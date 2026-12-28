package persistent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	channelpkg "github.com/TekkenSteve/GoAgent/internal/usecase/channel"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ChannelRepo persists IM Center instances, group/DM bindings, thread links,
// and immutable audit events in Postgres (module: channel) via sqlc.
type ChannelRepo struct {
	queries *sqlcgen.Queries
}

var _ channelpkg.Store = (*ChannelRepo)(nil)

// NewChannelRepo creates the PostgreSQL repository for IM Center tables.
func NewChannelRepo(pg *postgres.Postgres) *ChannelRepo {
	return &ChannelRepo{queries: sqlcgen.New(pg.Pool)}
}

// UpsertChannelInstance inserts or updates an IM bot instance within its tenant.
func (r *ChannelRepo) UpsertChannelInstance(ctx context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error) {
	rpm := clampInt32(inst.RateLimitRPM)

	row, err := r.queries.UpsertChannelInstance(ctx, sqlcgen.UpsertChannelInstanceParams{
		InstanceID:      inst.InstanceID,
		AccountID:       inst.AccountID,
		ProjectID:       inst.ProjectID,
		Platform:        string(inst.Platform),
		BotName:         inst.BotName,
		GatewayKind:     inst.GatewayKind,
		GatewayEndpoint: inst.GatewayEndpoint,
		ExternalBotID:   inst.ExternalBotID,
		RateLimitRpm:    rpm,
		Enabled:         inst.Enabled,
		Metadata:        inst.Metadata,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.ChannelInstance{}, entity.ErrChannelConflict
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == _pgUniqueViolationCode {
		return entity.ChannelInstance{}, fmt.Errorf("%w: %s", entity.ErrChannelConflict, pgErr.ConstraintName)
	}

	if err != nil {
		return entity.ChannelInstance{}, fmt.Errorf("upsert channel instance: %w", err)
	}

	return channelInstanceFromRow(&row), nil
}

// GetChannelInstance fetches one tenant-scoped IM bot instance.
func (r *ChannelRepo) GetChannelInstance(ctx context.Context, accountID, instanceID string) (entity.ChannelInstance, error) {
	row, err := r.queries.GetChannelInstance(ctx, sqlcgen.GetChannelInstanceParams{
		AccountID:  accountID,
		InstanceID: instanceID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.ChannelInstance{}, entity.ErrChannelNotFound
	}

	if err != nil {
		return entity.ChannelInstance{}, fmt.Errorf("get channel instance: %w", err)
	}

	return channelInstanceFromRow(&row), nil
}

// ListChannelInstances returns all IM bot instances for a tenant project.
func (r *ChannelRepo) ListChannelInstances(ctx context.Context, accountID, projectID string) ([]entity.ChannelInstance, error) {
	rows, err := r.queries.ListChannelInstances(ctx, sqlcgen.ListChannelInstancesParams{
		AccountID: accountID,
		ProjectID: projectID,
	})
	if err != nil {
		return nil, fmt.Errorf("list channel instances: %w", err)
	}

	out := make([]entity.ChannelInstance, 0, len(rows))
	for i := range rows {
		out = append(out, channelInstanceFromRow(&rows[i]))
	}

	return out, nil
}

// UpsertChannelBinding creates or updates a group/DM binding.
func (r *ChannelRepo) UpsertChannelBinding(ctx context.Context, binding *entity.ChannelBinding) (entity.ChannelBinding, error) {
	allowedBytes, err := json.Marshal(binding.AllowedUserIDs)
	if err != nil {
		return entity.ChannelBinding{}, fmt.Errorf("marshal allowed_user_ids: %w", err)
	}

	row, err := r.queries.UpsertChannelBinding(ctx, sqlcgen.UpsertChannelBindingParams{
		BindingID:         binding.BindingID,
		AccountID:         binding.AccountID,
		ProjectID:         binding.ProjectID,
		InstanceID:        binding.InstanceID,
		ChatScope:         binding.ChatScope,
		ExternalChatID:    binding.ExternalChatID,
		TriggerMode:       binding.TriggerMode,
		TriggerPrefix:     binding.TriggerPrefix,
		AllowedUserIds:    allowedBytes,
		TargetBackendKind: binding.TargetBackendKind,
		TargetBackendName: binding.TargetBackendName,
		AgentID:           binding.AgentID,
		ModelRef:          binding.ModelRef,
		McpProfileID:      binding.MCPProfileID,
		SystemPrompt:      binding.SystemPrompt,
		Enabled:           binding.Enabled,
		Metadata:          binding.Metadata,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.ChannelBinding{}, entity.ErrChannelConflict
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == _pgUniqueViolationCode {
		return entity.ChannelBinding{}, fmt.Errorf("%w: %s", entity.ErrChannelConflict, pgErr.ConstraintName)
	}

	if err != nil {
		return entity.ChannelBinding{}, fmt.Errorf("upsert channel binding: %w", err)
	}

	return channelBindingFromRow(&row)
}

// GetChannelBinding fetches one tenant-scoped binding by ID.
func (r *ChannelRepo) GetChannelBinding(ctx context.Context, accountID, bindingID string) (entity.ChannelBinding, error) {
	row, err := r.queries.GetChannelBinding(ctx, sqlcgen.GetChannelBindingParams{
		AccountID: accountID,
		BindingID: bindingID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.ChannelBinding{}, entity.ErrChannelNotFound
	}

	if err != nil {
		return entity.ChannelBinding{}, fmt.Errorf("get channel binding: %w", err)
	}

	return channelBindingFromRow(&row)
}

// ListChannelBindings lists IM bindings for a tenant project.
func (r *ChannelRepo) ListChannelBindings(ctx context.Context, accountID, projectID, instanceID string) ([]entity.ChannelBinding, error) {
	rows, err := r.queries.ListChannelBindings(ctx, sqlcgen.ListChannelBindingsParams{
		AccountID:  accountID,
		ProjectID:  projectID,
		InstanceID: instanceID,
	})
	if err != nil {
		return nil, fmt.Errorf("list channel bindings: %w", err)
	}

	return mapChannelBindings(rows)
}

// MatchChannelBindings finds enabled candidate bindings matching an inbound chat.
func (r *ChannelRepo) MatchChannelBindings(ctx context.Context, accountID, instanceID, chatScope, externalChatID string) ([]entity.ChannelBinding, error) {
	rows, err := r.queries.MatchChannelBindings(ctx, sqlcgen.MatchChannelBindingsParams{
		AccountID:      accountID,
		InstanceID:     instanceID,
		ChatScope:      chatScope,
		ExternalChatID: externalChatID,
	})
	if err != nil {
		return nil, fmt.Errorf("match channel bindings: %w", err)
	}

	return mapChannelBindings(rows)
}

// DeleteChannelBinding removes a binding inside its tenant project.
func (r *ChannelRepo) DeleteChannelBinding(ctx context.Context, accountID, projectID, bindingID string) error {
	affected, err := r.queries.DeleteChannelBinding(ctx, sqlcgen.DeleteChannelBindingParams{
		AccountID: accountID,
		ProjectID: projectID,
		BindingID: bindingID,
	})
	if err != nil {
		return fmt.Errorf("delete channel binding: %w", err)
	}

	if affected == 0 {
		return entity.ErrChannelNotFound
	}

	return nil
}

// GetChannelThreadLink resolves an existing IM-to-AgentOS thread link.
func (r *ChannelRepo) GetChannelThreadLink(ctx context.Context, accountID, instanceID, externalChatID, externalThreadID string) (entity.ChannelThreadLink, error) {
	row, err := r.queries.GetChannelThreadLink(ctx, sqlcgen.GetChannelThreadLinkParams{
		AccountID:        accountID,
		InstanceID:       instanceID,
		ExternalChatID:   externalChatID,
		ExternalThreadID: externalThreadID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.ChannelThreadLink{}, entity.ErrChannelNotFound
	}

	if err != nil {
		return entity.ChannelThreadLink{}, fmt.Errorf("get channel thread link: %w", err)
	}

	return channelThreadLinkFromRow(&row), nil
}

// UpsertChannelThreadLink stores or updates the active run on an IM thread link.
func (r *ChannelRepo) UpsertChannelThreadLink(ctx context.Context, link *entity.ChannelThreadLink) (entity.ChannelThreadLink, error) {
	row, err := r.queries.UpsertChannelThreadLink(ctx, sqlcgen.UpsertChannelThreadLinkParams{
		LinkID:           link.LinkID,
		AccountID:        link.AccountID,
		ProjectID:        link.ProjectID,
		InstanceID:       link.InstanceID,
		ExternalChatID:   link.ExternalChatID,
		ExternalThreadID: link.ExternalThreadID,
		ThreadID:         link.ThreadID,
		ActiveRunID:      link.ActiveRunID,
	})
	if err != nil {
		return entity.ChannelThreadLink{}, fmt.Errorf("upsert channel thread link: %w", err)
	}

	return channelThreadLinkFromRow(&row), nil
}

// InsertChannelAuditEvent appends one immutable IM audit record.
func (r *ChannelRepo) InsertChannelAuditEvent(ctx context.Context, evt *entity.ChannelAuditEvent) (entity.ChannelAuditEvent, error) {
	row, err := r.queries.InsertChannelAuditEvent(ctx, sqlcgen.InsertChannelAuditEventParams{
		EventID:        evt.EventID,
		AccountID:      evt.AccountID,
		ProjectID:      evt.ProjectID,
		InstanceID:     evt.InstanceID,
		BindingID:      evt.BindingID,
		Platform:       evt.Platform,
		ChatScope:      evt.ChatScope,
		ExternalChatID: evt.ExternalChatID,
		ExternalUserID: evt.ExternalUserID,
		EventKind:      evt.EventKind,
		Decision:       evt.Decision,
		Reason:         evt.Reason,
		RunID:          evt.RunID,
		ActionID:       evt.ActionID,
		Metadata:       evt.Metadata,
	})
	if err != nil {
		return entity.ChannelAuditEvent{}, fmt.Errorf("insert channel audit event: %w", err)
	}

	return channelAuditEventFromRow(&row), nil
}

// ListChannelAuditEvents queries recent immutable IM audit events.
func (r *ChannelRepo) ListChannelAuditEvents(ctx context.Context, accountID, projectID, decision, bindingID string, limit int) ([]entity.ChannelAuditEvent, error) {
	rows, err := r.queries.ListChannelAuditEvents(ctx, sqlcgen.ListChannelAuditEventsParams{
		AccountID: accountID,
		ProjectID: projectID,
		Limit:     clampInt32(limit),
		Decision:  decision,
		BindingID: bindingID,
	})
	if err != nil {
		return nil, fmt.Errorf("list channel audit events: %w", err)
	}

	out := make([]entity.ChannelAuditEvent, 0, len(rows))
	for i := range rows {
		out = append(out, channelAuditEventFromRow(&rows[i]))
	}

	return out, nil
}

// CountChannelAuditEventsByDecision aggregates monitoring counts by decision.
func (r *ChannelRepo) CountChannelAuditEventsByDecision(ctx context.Context, accountID, projectID string) (map[string]int64, error) {
	rows, err := r.queries.CountChannelAuditEventsByDecision(ctx, sqlcgen.CountChannelAuditEventsByDecisionParams{
		AccountID: accountID,
		ProjectID: projectID,
	})
	if err != nil {
		return nil, fmt.Errorf("count channel audit events: %w", err)
	}

	counts := make(map[string]int64, len(rows))
	for i := range rows {
		counts[rows[i].Decision] = rows[i].Total
	}

	return counts, nil
}

func mapChannelBindings(rows []sqlcgen.ChannelBinding) ([]entity.ChannelBinding, error) {
	out := make([]entity.ChannelBinding, 0, len(rows))
	for i := range rows {
		b, err := channelBindingFromRow(&rows[i])
		if err != nil {
			return nil, err
		}

		out = append(out, b)
	}

	return out, nil
}

func channelInstanceFromRow(row *sqlcgen.ChannelInstance) entity.ChannelInstance {
	return entity.ChannelInstance{
		InstanceID:      row.InstanceID,
		AccountID:       row.AccountID,
		ProjectID:       row.ProjectID,
		Platform:        entity.ChannelPlatform(row.Platform),
		BotName:         row.BotName,
		GatewayKind:     row.GatewayKind,
		GatewayEndpoint: row.GatewayEndpoint,
		ExternalBotID:   row.ExternalBotID,
		RateLimitRPM:    int(row.RateLimitRpm),
		Enabled:         row.Enabled,
		Metadata:        row.Metadata,
		CreatedAt:       row.CreatedAt,
		UpdatedAt:       row.UpdatedAt,
	}
}

func channelBindingFromRow(row *sqlcgen.ChannelBinding) (entity.ChannelBinding, error) {
	var allowed []string
	if len(row.AllowedUserIds) > 0 {
		if err := json.Unmarshal(row.AllowedUserIds, &allowed); err != nil {
			return entity.ChannelBinding{}, fmt.Errorf("decode allowed_user_ids: %w", err)
		}
	}

	if allowed == nil {
		allowed = []string{}
	}

	return entity.ChannelBinding{
		BindingID:      row.BindingID,
		AccountID:      row.AccountID,
		ProjectID:      row.ProjectID,
		InstanceID:     row.InstanceID,
		ChatScope:      row.ChatScope,
		ExternalChatID: row.ExternalChatID,
		ChannelTriggerPolicy: entity.ChannelTriggerPolicy{
			TriggerMode:    row.TriggerMode,
			TriggerPrefix:  row.TriggerPrefix,
			AllowedUserIDs: allowed,
		},
		ChannelRouteTarget: entity.ChannelRouteTarget{
			TargetBackendKind: row.TargetBackendKind,
			TargetBackendName: row.TargetBackendName,
			AgentID:           row.AgentID,
			ModelRef:          row.ModelRef,
			MCPProfileID:      row.McpProfileID,
			SystemPrompt:      row.SystemPrompt,
		},
		Enabled:   row.Enabled,
		Metadata:  row.Metadata,
		CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt,
	}, nil
}

func channelThreadLinkFromRow(row *sqlcgen.ChannelThreadLink) entity.ChannelThreadLink {
	return entity.ChannelThreadLink{
		LinkID:           row.LinkID,
		AccountID:        row.AccountID,
		ProjectID:        row.ProjectID,
		InstanceID:       row.InstanceID,
		ExternalChatID:   row.ExternalChatID,
		ExternalThreadID: row.ExternalThreadID,
		ThreadID:         row.ThreadID,
		ActiveRunID:      row.ActiveRunID,
		UpdatedAt:        row.UpdatedAt,
	}
}

func channelAuditEventFromRow(row *sqlcgen.ChannelAuditEvent) entity.ChannelAuditEvent {
	return entity.ChannelAuditEvent{
		EventID:        row.EventID,
		AccountID:      row.AccountID,
		ProjectID:      row.ProjectID,
		InstanceID:     row.InstanceID,
		BindingID:      row.BindingID,
		Platform:       row.Platform,
		ChatScope:      row.ChatScope,
		ExternalChatID: row.ExternalChatID,
		ExternalUserID: row.ExternalUserID,
		EventKind:      row.EventKind,
		Decision:       row.Decision,
		Reason:         row.Reason,
		RunID:          row.RunID,
		ActionID:       row.ActionID,
		Metadata:       row.Metadata,
		CreatedAt:      row.CreatedAt,
	}
}
