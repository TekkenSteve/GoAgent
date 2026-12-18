package v1

import (
	"context"
	"errors"
	"net/http"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	mcppkg "github.com/TekkenSteve/GoAgent/internal/usecase/mcp"
	"github.com/gofiber/fiber/v2"
)

// MCPProfileService manages tenant-scoped MCP Hub profile bindings, run-dispatch
// resolution, and high-risk tool approval gating.
type MCPProfileService interface {
	Upsert(ctx context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error)
	Get(ctx context.Context, accountID, projectID, profileID string) (entity.MCPProfile, error)
	List(ctx context.Context, accountID, projectID string, onlyEnabled bool) ([]entity.MCPProfile, error)
	Delete(ctx context.Context, accountID, projectID, profileID string) error
	ResolveForRun(ctx context.Context, principal agentoscore.Principal, scope agentoscore.TenantScope, profileID, backendName string) (entity.MCPProfile, error)
	EvaluateToolCall(ctx context.Context, principal agentoscore.Principal, scope agentoscore.TenantScope, req *mcppkg.ToolEvaluationRequest) (mcppkg.ToolEvaluationDecision, error)
}

// @Summary     Create or update an MCP Hub profile
// @Description Registers or updates an MCP Gateway profile (Bifrost, ContextForge, or custom) with tool allowlists and approval-required high-risk tool patterns.
// @ID          agentos-upsert-mcp-profile
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSUpsertMCPProfile true "MCP profile definition"
// @Success     200 {object} response.AgentOSMCPProfile
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/mcp/profiles [post]
func (r *V1) upsertAgentOSMCPProfile(ctx *fiber.Ctx) error {
	if r.mcpProfiles == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")
	}

	var req request.AgentOSUpsertMCPProfile
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid mcp profile payload")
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

	profile := entity.MCPProfile{
		ProfileID:             req.ProfileID,
		AccountID:             scope.AccountID,
		ProjectID:             scope.ProjectID,
		Name:                  req.Name,
		Description:           req.Description,
		GatewayKind:           entity.MCPGatewayKind(req.GatewayKind),
		GatewayEndpoint:       req.GatewayEndpoint,
		VirtualKeyRef:         req.VirtualKeyRef,
		AllowedTools:          req.AllowedTools,
		ApprovalRequiredTools: req.ApprovalRequiredTools,
		Metadata:              req.Metadata,
		Enabled:               enabled,
	}

	saved, err := r.mcpProfiles.Upsert(ctx.UserContext(), &profile)
	if err != nil {
		return mcpProfileError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(mcpProfileToResponse(&saved))
}

// @Summary     List MCP Hub profiles
// @Description Lists MCP Gateway profiles belonging to the authenticated tenant and project.
// @ID          agentos-list-mcp-profiles
// @Tags        agentos
// @Produce     json
// @Param       project_id query string true "Project ID"
// @Param       only_enabled query bool false "Filter to enabled profiles only"
// @Success     200 {array} response.AgentOSMCPProfile
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/mcp/profiles [get]
func (r *V1) listAgentOSMCPProfiles(ctx *fiber.Ctx) error {
	if r.mcpProfiles == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")
	}

	scope, ok := r.tenantFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionProcessRead, "project")
	if !ok {
		return nil
	}

	onlyEnabled := strings.EqualFold(strings.TrimSpace(ctx.Query("only_enabled")), "true")

	profiles, err := r.mcpProfiles.List(ctx.UserContext(), scope.AccountID, scope.ProjectID, onlyEnabled)
	if err != nil {
		return mcpProfileError(ctx, err)
	}

	out := make([]response.AgentOSMCPProfile, 0, len(profiles))
	for i := range profiles {
		out = append(out, mcpProfileToResponse(&profiles[i]))
	}

	return ctx.Status(http.StatusOK).JSON(out)
}

// @Summary     Get one MCP Hub profile
// @Description Fetches a single MCP Gateway profile scoped to the authenticated tenant and project.
// @ID          agentos-get-mcp-profile
// @Tags        agentos
// @Produce     json
// @Param       profile_id path string true "MCP Profile ID"
// @Param       project_id query string true "Project ID"
// @Success     200 {object} response.AgentOSMCPProfile
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/mcp/profiles/{profile_id} [get]
func (r *V1) getAgentOSMCPProfile(ctx *fiber.Ctx) error {
	if r.mcpProfiles == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")
	}

	profileID := strings.TrimSpace(ctx.Params("profile_id"))

	_, scope, ok := r.tenantObjectFromRequest(ctx, ctx.Query("project_id"), "mcp:read", "mcp_profile", profileID)
	if !ok {
		return nil
	}

	profile, err := r.mcpProfiles.Get(ctx.UserContext(), scope.AccountID, scope.ProjectID, profileID)
	if err != nil {
		return mcpProfileError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(mcpProfileToResponse(&profile))
}

// @Summary     Delete an MCP Hub profile
// @Description Removes a tenant-scoped MCP Gateway profile and cleans up its authorization bindings.
// @ID          agentos-delete-mcp-profile
// @Tags        agentos
// @Produce     json
// @Param       profile_id path string true "MCP Profile ID"
// @Param       project_id query string true "Project ID"
// @Success     204
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/mcp/profiles/{profile_id} [delete]
func (r *V1) deleteAgentOSMCPProfile(ctx *fiber.Ctx) error {
	if r.mcpProfiles == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")
	}

	profileID := strings.TrimSpace(ctx.Params("profile_id"))

	_, scope, ok := r.tenantObjectFromRequest(ctx, ctx.Query("project_id"), "mcp:manage", "mcp_profile", profileID)
	if !ok {
		return nil
	}

	if err := r.mcpProfiles.Delete(ctx.UserContext(), scope.AccountID, scope.ProjectID, profileID); err != nil {
		return mcpProfileError(ctx, err)
	}

	return ctx.SendStatus(http.StatusNoContent)
}

// @Summary     Evaluate an MCP tool call against profile policy
// @Description Evaluates whether a tool call is allowed and whether it requires human approval; optionally creates a waiting_approval GovernedAction.
// @ID          agentos-evaluate-mcp-tool
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       profile_id path string true "MCP Profile ID"
// @Param       request body request.AgentOSEvaluateMCPTool true "Tool evaluation payload"
// @Success     200 {object} response.AgentOSMCPToolEvaluation
// @Success     202 {object} response.AgentOSMCPToolEvaluation
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     501 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/mcp/profiles/{profile_id}/evaluate [post]
func (r *V1) evaluateAgentOSMCPTool(ctx *fiber.Ctx) error {
	if r.mcpProfiles == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")
	}

	var req request.AgentOSEvaluateMCPTool
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid mcp tool evaluation payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	profileID := strings.TrimSpace(ctx.Params("profile_id"))

	principal, scope, ok := r.tenantObjectFromRequest(ctx, req.ProjectID, "mcp:use", "mcp_profile", profileID)
	if !ok {
		return nil
	}

	decision, err := r.mcpProfiles.EvaluateToolCall(ctx.UserContext(), principal, scope, &mcppkg.ToolEvaluationRequest{
		ProfileID:              profileID,
		ToolName:               req.ToolName,
		RunID:                  req.RunID,
		ProcessID:              req.ProcessID,
		ActionID:               req.ActionID,
		IdempotencyKey:         req.IdempotencyKey,
		Intent:                 req.Intent,
		ApprovalTimeoutSeconds: req.ApprovalTimeoutSeconds,
		RequestApproval:        req.RequestApproval,
	})
	if err != nil {
		return mcpProfileError(ctx, err)
	}

	status := http.StatusOK
	if decision.GovernedAction != nil {
		status = http.StatusAccepted
	}

	return ctx.Status(status).JSON(response.AgentOSMCPToolEvaluation{
		ProfileID:        decision.ProfileID,
		ToolName:         decision.ToolName,
		Allowed:          decision.Allowed,
		RequiresApproval: decision.RequiresApproval,
		Reason:           decision.Reason,
		GovernedAction:   decision.GovernedAction,
	})
}

func mcpProfileToResponse(p *entity.MCPProfile) response.AgentOSMCPProfile {
	return response.AgentOSMCPProfile{
		ProfileID:             p.ProfileID,
		AccountID:             p.AccountID,
		ProjectID:             p.ProjectID,
		Name:                  p.Name,
		Description:           p.Description,
		GatewayKind:           string(p.GatewayKind),
		GatewayEndpoint:       p.GatewayEndpoint,
		VirtualKeyRef:         p.VirtualKeyRef,
		AllowedTools:          p.AllowedTools,
		ApprovalRequiredTools: p.ApprovalRequiredTools,
		Metadata:              p.Metadata,
		Enabled:               p.Enabled,
		CreatedAt:             p.CreatedAt,
		UpdatedAt:             p.UpdatedAt,
	}
}

func mcpProfileErrorStatus(err error) (status int, msg string) {
	switch {
	case errors.Is(err, entity.ErrInvalidMCPProfile):
		return http.StatusBadRequest, err.Error()
	case errors.Is(err, entity.ErrMCPProfileNotFound):
		return http.StatusNotFound, err.Error()
	case errors.Is(err, entity.ErrMCPProfileConflict), errors.Is(err, entity.ErrMCPProfileDisabled):
		return http.StatusConflict, err.Error()
	case errors.Is(err, agentoscore.ErrForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, errors.ErrUnsupported):
		return http.StatusNotImplemented, err.Error()
	default:
		return http.StatusInternalServerError, "mcp profile operation failed"
	}
}

func mcpProfileError(ctx *fiber.Ctx, err error) error {
	status, msg := mcpProfileErrorStatus(err)

	return errorResponse(ctx, status, msg)
}
