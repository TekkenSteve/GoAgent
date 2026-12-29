package v1

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/middleware"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	channelpkg "github.com/TekkenSteve/GoAgent/internal/usecase/channel"
	"github.com/gofiber/fiber/v2"
)

// ChannelService governs IM bot instances, group/DM bindings, fail-closed
// inbound dispatch, interactive approval card callbacks, and immutable audits.
type ChannelService interface {
	UpsertInstance(ctx context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error)
	ListInstances(ctx context.Context, accountID, projectID string) ([]entity.ChannelInstance, error)
	UpsertBinding(ctx context.Context, binding *entity.ChannelBinding) (entity.ChannelBinding, error)
	ListBindings(ctx context.Context, accountID, projectID, instanceID string) ([]entity.ChannelBinding, error)
	DeleteBinding(ctx context.Context, accountID, projectID, bindingID string) error
	HandleInbound(ctx context.Context, caller agentoscore.Principal, msg *channelpkg.InboundMessage) (channelpkg.InboundResult, error)
	HandleApprovalCallback(ctx context.Context, caller agentoscore.Principal, req *channelpkg.ApprovalCallbackRequest) (channelpkg.ApprovalCallbackResult, error)
	ListAudits(ctx context.Context, accountID, projectID, decision, bindingID string, limit int) (channelpkg.AuditReport, error)
}

// @Summary     Register or update an IM bot instance
// @Description Registers an IM bot configured on Koishi+Satori or octop-gateway with tenant isolation and RPM rate limiting.
// @ID          agentos-upsert-channel-instance
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSUpsertChannelInstance true "IM bot instance definition"
// @Success     200 {object} response.AgentOSChannelInstance
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/instances [post]
func (r *V1) upsertAgentOSChannelInstance(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	var req request.AgentOSUpsertChannelInstance
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid channel instance payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	scope, ok := r.tenantFromRequest(ctx, req.ProjectID, agentoscore.ActionProcessWrite, "project")
	if !ok {
		return nil
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	inst := entity.ChannelInstance{
		InstanceID:      req.InstanceID,
		AccountID:       scope.AccountID,
		ProjectID:       scope.ProjectID,
		Platform:        entity.ChannelPlatform(req.Platform),
		BotName:         req.BotName,
		GatewayKind:     req.GatewayKind,
		GatewayEndpoint: req.GatewayEndpoint,
		ExternalBotID:   req.ExternalBotID,
		RateLimitRPM:    req.RateLimitRPM,
		Enabled:         enabled,
		Metadata:        req.Metadata,
	}

	saved, err := r.channels.UpsertInstance(ctx.UserContext(), &inst)
	if err != nil {
		return channelError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(channelInstanceToResponse(&saved))
}

// @Summary     List IM bot instances
// @Description Lists configured IM bot instances belonging to the authenticated tenant and project.
// @ID          agentos-list-channel-instances
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Success     200 {array} response.AgentOSChannelInstance
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/instances [get]
func (r *V1) listAgentOSChannelInstances(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	scope, ok := r.tenantFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionProcessRead, "project")
	if !ok {
		return nil
	}

	items, err := r.channels.ListInstances(ctx.UserContext(), scope.AccountID, scope.ProjectID)
	if err != nil {
		return channelError(ctx, err)
	}

	out := make([]response.AgentOSChannelInstance, 0, len(items))
	for i := range items {
		out = append(out, channelInstanceToResponse(&items[i]))
	}

	return ctx.Status(http.StatusOK).JSON(out)
}

// @Summary     Create or update an IM group/DM binding
// @Description Binds a specific IM group or DM (or wildcard) to an AgentOS backend, trigger rule, allowlist, and optional MCP profile.
// @ID          agentos-upsert-channel-binding
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSUpsertChannelBinding true "IM binding payload"
// @Success     200 {object} response.AgentOSChannelBinding
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/bindings [put]
func (r *V1) upsertAgentOSChannelBinding(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	var req request.AgentOSUpsertChannelBinding
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid channel binding payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	scope, ok := r.tenantFromRequest(ctx, req.ProjectID, agentoscore.ActionProcessWrite, "project")
	if !ok {
		return nil
	}

	enabled := true
	if req.Enabled != nil {
		enabled = *req.Enabled
	}

	binding := entity.ChannelBinding{
		BindingID:      req.BindingID,
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		InstanceID:     req.InstanceID,
		ChatScope:      req.ChatScope,
		ExternalChatID: req.ExternalChatID,
		ChannelTriggerPolicy: entity.ChannelTriggerPolicy{
			TriggerMode:    req.TriggerMode,
			TriggerPrefix:  req.TriggerPrefix,
			AllowedUserIDs: req.AllowedUserIDs,
		},
		ChannelRouteTarget: entity.ChannelRouteTarget{
			TargetBackendKind: req.TargetBackendKind,
			TargetBackendName: req.TargetBackendName,
			AgentID:           req.AgentID,
			ModelRef:          req.ModelRef,
			MCPProfileID:      req.MCPProfileID,
			SystemPrompt:      req.SystemPrompt,
		},
		Enabled:  enabled,
		Metadata: req.Metadata,
	}

	saved, err := r.channels.UpsertBinding(ctx.UserContext(), &binding)
	if err != nil {
		return channelError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(channelBindingToResponse(&saved))
}

// @Summary     List IM group/DM bindings
// @Description Lists IM group and DM bindings for the authenticated tenant project.
// @ID          agentos-list-channel-bindings
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Param       instance_id query string false "Optional IM bot instance filter"
// @Success     200 {array} response.AgentOSChannelBinding
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/bindings [get]
func (r *V1) listAgentOSChannelBindings(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	scope, ok := r.tenantFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionProcessRead, "project")
	if !ok {
		return nil
	}

	items, err := r.channels.ListBindings(ctx.UserContext(), scope.AccountID, scope.ProjectID, ctx.Query("instance_id"))
	if err != nil {
		return channelError(ctx, err)
	}

	out := make([]response.AgentOSChannelBinding, 0, len(items))
	for i := range items {
		out = append(out, channelBindingToResponse(&items[i]))
	}

	return ctx.Status(http.StatusOK).JSON(out)
}

// @Summary     Delete an IM group/DM binding
// @Description Removes a channel binding and cleans up its OpenFGA relationship tuple.
// @ID          agentos-delete-channel-binding
// @Tags        agentos
// @Produce     json
// @Param       binding_id path string true "Binding ID"
// @Param       project_id query string true "Project ID"
// @Success     204
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/bindings/{binding_id} [delete]
func (r *V1) deleteAgentOSChannelBinding(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	return r.deleteTenantObject(ctx, "binding_id", "channel:manage", "im_binding", func(accountID, projectID, objectID string) error {
		return r.channels.DeleteBinding(ctx.UserContext(), accountID, projectID, objectID)
	}, channelError)
}

// @Summary     Receive normalized inbound IM message
// @Description Enforces fail-closed group/DM binding, trigger mode, OpenFGA + allowlist authorization, RPM rate limiting, thread linking, and immutable audit logging.
// @ID          agentos-channel-inbound
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSChannelInbound true "Normalized inbound IM event"
// @Success     202 {object} response.AgentOSChannelInboundResult
// @Success     200 {object} response.AgentOSChannelInboundResult
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     429 {object} response.Error
// @Failure     501 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/inbound [post]
func (r *V1) handleAgentOSChannelInbound(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	var req request.AgentOSChannelInbound
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid inbound channel payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	principal, ok := middleware.PrincipalFromCtx(ctx)
	if !ok {
		return errorResponse(ctx, http.StatusUnauthorized, "authentication required")
	}

	res, err := r.channels.HandleInbound(ctx.UserContext(), principal, &channelpkg.InboundMessage{
		EventID:           req.EventID,
		InstanceID:        req.InstanceID,
		Platform:          req.Platform,
		ChatScope:         req.ChatScope,
		ExternalChatID:    req.ExternalChatID,
		ExternalThreadID:  req.ExternalThreadID,
		ExternalUserID:    req.ExternalUserID,
		Text:              req.Text,
		MentionedBot:      req.MentionedBot,
		ContinueActiveRun: req.ContinueActiveRun,
	})
	if err != nil {
		return channelError(ctx, err)
	}

	status := http.StatusAccepted
	if res.Decision == entity.ChannelDecisionIgnoredTrigger {
		status = http.StatusOK
	}

	return ctx.Status(status).JSON(response.AgentOSChannelInboundResult{
		Decision:     res.Decision,
		Reason:       res.Reason,
		BindingID:    res.BindingID,
		ThreadID:     res.ThreadID,
		RunID:        res.RunID,
		Signaled:     res.Signaled,
		AuditEventID: res.AuditEventID,
	})
}

// @Summary     Resolve GovernedAction approval from an interactive IM card
// @Description Verifies OpenFGA channel:approve permission, resolves the pending GoAgent GovernedAction, and appends an immutable audit record.
// @ID          agentos-channel-approval-callback
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSChannelApprovalCallback true "IM approval card callback payload"
// @Success     200 {object} response.AgentOSChannelApprovalResult
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     501 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/approvals/callback [post]
func (r *V1) handleAgentOSChannelApprovalCallback(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	var req request.AgentOSChannelApprovalCallback
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid approval callback payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	principal, ok := middleware.PrincipalFromCtx(ctx)
	if !ok {
		return errorResponse(ctx, http.StatusUnauthorized, "authentication required")
	}

	res, err := r.channels.HandleApprovalCallback(ctx.UserContext(), principal, &channelpkg.ApprovalCallbackRequest{
		EventID:        req.EventID,
		BindingID:      req.BindingID,
		ActionID:       req.ActionID,
		ExternalUserID: req.ExternalUserID,
		Approved:       req.Approved,
		Reason:         req.Reason,
	})
	if err != nil {
		return channelError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(response.AgentOSChannelApprovalResult{
		Decision:     res.Decision,
		AuditEventID: res.AuditEventID,
		ActionStatus: res.ActionStatus,
	})
}

// @Summary     List immutable IM audit events and permission monitoring summary
// @Description Returns append-only IM governance audit events alongside aggregated decision counters (dispatched, denied_authz, denied_unbound, denied_rate_limit, approvals).
// @ID          agentos-list-channel-audits
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Param       decision query string false "Optional decision filter"
// @Param       binding_id query string false "Optional binding filter"
// @Param       limit query int false "Max rows (default 100, max 500)"
// @Success     200 {object} response.AgentOSChannelAuditReport
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/channels/audits [get]
func (r *V1) listAgentOSChannelAudits(ctx *fiber.Ctx) error {
	if r.channels == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos im center is not configured")
	}

	scope, ok := r.tenantFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionProcessRead, "project")
	if !ok {
		return nil
	}

	var limit int

	if rawLimit := strings.TrimSpace(ctx.Query("limit")); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			return errorResponse(ctx, http.StatusBadRequest, "limit must be a positive integer")
		}

		limit = parsed
	}

	report, err := r.channels.ListAudits(ctx.UserContext(), scope.AccountID, scope.ProjectID, ctx.Query("decision"), ctx.Query("binding_id"), limit)
	if err != nil {
		return channelError(ctx, err)
	}

	events := make([]response.AgentOSChannelAuditEvent, 0, len(report.Events))
	for i := range report.Events {
		e := &report.Events[i]
		events = append(events, response.AgentOSChannelAuditEvent{
			EventID:        e.EventID,
			AccountID:      e.AccountID,
			ProjectID:      e.ProjectID,
			InstanceID:     e.InstanceID,
			BindingID:      e.BindingID,
			Platform:       e.Platform,
			ChatScope:      e.ChatScope,
			ExternalChatID: e.ExternalChatID,
			ExternalUserID: e.ExternalUserID,
			EventKind:      e.EventKind,
			Decision:       e.Decision,
			Reason:         e.Reason,
			RunID:          e.RunID,
			ActionID:       e.ActionID,
			Metadata:       e.Metadata,
			CreatedAt:      e.CreatedAt,
		})
	}

	return ctx.Status(http.StatusOK).JSON(response.AgentOSChannelAuditReport{
		CountsByDecision: report.CountsByDecision,
		Events:           events,
	})
}

func channelInstanceToResponse(c *entity.ChannelInstance) response.AgentOSChannelInstance {
	return response.AgentOSChannelInstance{
		InstanceID:      c.InstanceID,
		AccountID:       c.AccountID,
		ProjectID:       c.ProjectID,
		Platform:        string(c.Platform),
		BotName:         c.BotName,
		GatewayKind:     c.GatewayKind,
		GatewayEndpoint: c.GatewayEndpoint,
		ExternalBotID:   c.ExternalBotID,
		RateLimitRPM:    c.RateLimitRPM,
		Enabled:         c.Enabled,
		Metadata:        c.Metadata,
		CreatedAt:       c.CreatedAt,
		UpdatedAt:       c.UpdatedAt,
	}
}

func channelBindingToResponse(b *entity.ChannelBinding) response.AgentOSChannelBinding {
	return response.AgentOSChannelBinding{
		BindingID:         b.BindingID,
		AccountID:         b.AccountID,
		ProjectID:         b.ProjectID,
		InstanceID:        b.InstanceID,
		ChatScope:         b.ChatScope,
		ExternalChatID:    b.ExternalChatID,
		TriggerMode:       b.TriggerMode,
		TriggerPrefix:     b.TriggerPrefix,
		AllowedUserIDs:    b.AllowedUserIDs,
		TargetBackendKind: b.TargetBackendKind,
		TargetBackendName: b.TargetBackendName,
		AgentID:           b.AgentID,
		ModelRef:          b.ModelRef,
		MCPProfileID:      b.MCPProfileID,
		SystemPrompt:      b.SystemPrompt,
		Enabled:           b.Enabled,
		Metadata:          b.Metadata,
		CreatedAt:         b.CreatedAt,
		UpdatedAt:         b.UpdatedAt,
	}
}

func channelError(ctx *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, entity.ErrInvalidChannel):
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	case errors.Is(err, entity.ErrChannelNotFound):
		return errorResponse(ctx, http.StatusNotFound, err.Error())
	case errors.Is(err, entity.ErrChannelConflict), errors.Is(err, entity.ErrChannelDisabled):
		return errorResponse(ctx, http.StatusConflict, err.Error())
	case errors.Is(err, entity.ErrChannelRateLimited):
		return errorResponse(ctx, http.StatusTooManyRequests, err.Error())
	case errors.Is(err, agentoscore.ErrForbidden):
		return errorResponse(ctx, http.StatusForbidden, "forbidden")
	case errors.Is(err, errors.ErrUnsupported):
		return errorResponse(ctx, http.StatusNotImplemented, err.Error())
	default:
		return errorResponse(ctx, http.StatusInternalServerError, "channel operation failed")
	}
}
