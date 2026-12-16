package v1

import (
	"bytes"
	"errors"
	"fmt"
	"html/template"
	"net/http"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/gofiber/fiber/v2"
)

var (
	errPlanConsoleLimitNonNegative = errors.New("must be non-negative")
	errPlanConsoleLimitExceeded    = errors.New("must be less than or equal to")
)

const (
	agentOSPlanConsoleDefaultEventLimit    = 100
	agentOSPlanConsoleDefaultAuditLimit    = 50
	agentOSPlanConsoleDefaultArtifactLimit = 50
	agentOSPlanConsoleMaxEventLimit        = 500
	agentOSPlanConsoleMaxAuditLimit        = 200
	agentOSPlanConsoleMaxArtifactLimit     = 200
	inputResolutionParts                   = 3
)

// @Summary     AgentOS plan console
// @Description Render an operator console for one AgentOS RunPlan.
// @ID          agentos-plan-console
// @Tags        agentos
// @Accept      json
// @Produce     html
// @Param       plan_id path string true "Plan ID"
// @Param       project_id query string true "Project ID"
// @Param       event_limit query int false "Maximum events"
// @Param       audit_limit query int false "Maximum audit records"
// @Param       artifact_limit query int false "Maximum artifact refs"
// @Success     200 {string} string "HTML console"
// @Failure     400 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/plans/{plan_id}/console [get]
// The console renders run state, events, audits, and artifact refs for the plan.
func (r *V1) agentOSPlanConsole(ctx *fiber.Ctx) error {
	if r.planRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos plan runtime is not configured")
	}

	var req request.AgentOSPlanConsoleScope
	if err := ctx.QueryParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid console scope")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	eventLimit, err := agentOSPlanConsoleLimit("event_limit", req.EventLimit, agentOSPlanConsoleDefaultEventLimit, agentOSPlanConsoleMaxEventLimit)
	if err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	auditLimit, err := agentOSPlanConsoleLimit("audit_limit", req.AuditLimit, agentOSPlanConsoleDefaultAuditLimit, agentOSPlanConsoleMaxAuditLimit)
	if err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	artifactLimit, err := agentOSPlanConsoleLimit("artifact_limit", req.ArtifactLimit, agentOSPlanConsoleDefaultArtifactLimit, agentOSPlanConsoleMaxArtifactLimit)
	if err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	tenant, ok := r.tenantFromRequest(ctx, req.ProjectID, agentoscore.ActionPlanRead, "plan")
	if !ok {
		return nil
	}

	ref := agentos.PlanRef{
		PlanID:    ctx.Params("plan_id"),
		AccountID: tenant.AccountID,
		ProjectID: tenant.ProjectID,
	}

	data, err := r.collectPlanConsoleData(ctx, ref, eventLimit, auditLimit, artifactLimit)
	if err != nil {
		return agentOSError(ctx, err)
	}

	view := newAgentOSPlanConsoleView(&ref, &data.description, data.events, data.debugTraces, data.artifacts, data.audits)

	html, err := renderAgentOSPlanConsoleHTML(&view)
	if err != nil {
		return errorResponse(ctx, http.StatusInternalServerError, err.Error())
	}

	ctx.Set(fiber.HeaderContentType, fiber.MIMETextHTMLCharsetUTF8)

	return ctx.Status(http.StatusOK).Send(html)
}

func renderAgentOSPlanConsoleHTML(view *agentOSPlanConsoleView) ([]byte, error) {
	var body bytes.Buffer

	tmpl, err := template.New("agentos_plan_console").Parse(agentOSPlanConsoleHTML)
	if err != nil {
		return nil, fmt.Errorf("parse plan console template: %w", err)
	}

	if err := tmpl.Execute(&body, view); err != nil {
		return nil, fmt.Errorf("render plan console: %w", err)
	}

	return body.Bytes(), nil
}

type planConsoleData struct {
	description agentos.RunPlanDescription
	events      []agentos.PlanEvent
	debugTraces []agentos.PlanDebugTrace
	artifacts   []agentoscore.ArtifactRef
	audits      []agentos.PlanAuditRecord
}

func (r *V1) collectPlanConsoleData(ctx *fiber.Ctx, ref agentos.PlanRef, eventLimit, auditLimit, artifactLimit int) (planConsoleData, error) {
	description, err := r.planRuntime.DescribePlan(ctx.UserContext(), ref)
	if err != nil {
		return planConsoleData{}, err
	}

	events, err := r.planRuntime.ListPlanEvents(ctx.UserContext(), &agentos.PlanEventScope{
		PlanID: ref.PlanID, AccountID: ref.AccountID, ProjectID: ref.ProjectID, Limit: eventLimit,
	})
	if err != nil {
		return planConsoleData{}, err
	}

	debugTraces, err := r.planRuntime.ListPlanDebugTraces(ctx.UserContext(), &agentos.PlanDebugTraceScope{
		PlanID: ref.PlanID, AccountID: ref.AccountID, ProjectID: ref.ProjectID, Limit: eventLimit,
	})
	if err != nil {
		return planConsoleData{}, err
	}

	artifacts, err := r.planRuntime.ListPlanArtifacts(ctx.UserContext(), &agentos.PlanArtifactScope{
		PlanID: ref.PlanID, AccountID: ref.AccountID, ProjectID: ref.ProjectID, Limit: artifactLimit,
	})
	if err != nil {
		return planConsoleData{}, err
	}

	audits, err := r.planRuntime.ListPlanAudits(ctx.UserContext(), &agentos.PlanAuditScope{
		PlanID: ref.PlanID, AccountID: ref.AccountID, ProjectID: ref.ProjectID, Limit: auditLimit,
	})
	if err != nil {
		return planConsoleData{}, err
	}

	return planConsoleData{description: description, events: events, debugTraces: debugTraces, artifacts: artifacts, audits: audits}, nil
}

func agentOSPlanConsoleLimit(name string, requested, defaultValue, maxValue int) (int, error) {
	if requested < 0 {
		return 0, fmt.Errorf("%w: %s", errPlanConsoleLimitNonNegative, name)
	}

	if requested > maxValue {
		return 0, fmt.Errorf("%w: %s must be less than or equal to %d", errPlanConsoleLimitExceeded, name, maxValue)
	}

	if requested == 0 {
		return defaultValue, nil
	}

	return requested, nil
}
