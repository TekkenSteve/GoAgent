package v1

import (
	"context"
	"errors"
	"net/http"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/gofiber/fiber/v2"
)

// UsageFactService persists and queries immutable LLM usage evidence reported
// by Bifrost or external agent runtimes.
type UsageFactService interface {
	Record(ctx context.Context, fact *entity.UsageFact) (entity.UsageFactReceipt, error)
	Get(ctx context.Context, accountID, projectID, factID string) (entity.StoredUsageFact, error)
}

// @Summary     Record an immutable LLM usage fact
// @Description Persists immutable token and gateway-cost evidence (e.g. from Bifrost) scoped to the authenticated tenant. Identical replays converge idempotently.
// @ID          agentos-record-usage-fact
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSRecordUsageFact true "Immutable usage fact payload"
// @Success     201 {object} response.AgentOSUsageFactReceipt
// @Success     200 {object} response.AgentOSUsageFactReceipt
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     409 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/usage-facts [post]
func (r *V1) recordAgentOSUsageFact(ctx *fiber.Ctx) error {
	if r.usageFacts == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos usage facts metering is not configured")
	}

	var req request.AgentOSRecordUsageFact
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid usage fact payload")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	scope, ok := r.tenantFromRequest(ctx, req.ProjectID, agentoscore.ActionLedgerWrite, "usage_fact")
	if !ok {
		return nil
	}

	fact := usageFactFromRequest(&req, scope)

	receipt, err := r.usageFacts.Record(ctx.UserContext(), &fact)
	if err != nil {
		return usageFactError(ctx, err)
	}

	status := http.StatusCreated
	if receipt.Replay {
		status = http.StatusOK
	}

	return ctx.Status(status).JSON(response.AgentOSUsageFactReceipt{
		Fact:   storedUsageFactToResponse(&receipt.StoredUsageFact),
		Replay: receipt.Replay,
	})
}

// @Summary     Get an immutable LLM usage fact
// @Description Fetches a previously recorded usage fact scoped to the authenticated tenant and project.
// @ID          agentos-get-usage-fact
// @Tags        agentos
// @Produce     json
// @Param       fact_id path string true "Usage Fact ID"
// @Param       project_id query string true "Project ID"
// @Success     200 {object} response.AgentOSStoredUsageFact
// @Failure     400 {object} response.Error
// @Failure     401 {object} response.Error
// @Failure     403 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/usage-facts/{fact_id} [get]
func (r *V1) getAgentOSUsageFact(ctx *fiber.Ctx) error {
	if r.usageFacts == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos usage facts metering is not configured")
	}

	scope, ok := r.tenantFromRequest(ctx, ctx.Query("project_id"), agentoscore.ActionLedgerRead, "usage_fact")
	if !ok {
		return nil
	}

	stored, err := r.usageFacts.Get(ctx.UserContext(), scope.AccountID, scope.ProjectID, ctx.Params("fact_id"))
	if err != nil {
		return usageFactError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(storedUsageFactToResponse(&stored))
}

func usageFactFromRequest(req *request.AgentOSRecordUsageFact, scope agentoscore.TenantScope) entity.UsageFact {
	var amount *entity.NanoUSD

	if req.AmountNanoUSD != nil {
		v := entity.NanoUSD(*req.AmountNanoUSD)
		amount = &v
	}

	return entity.UsageFact{
		FactID:            req.FactID,
		AccountID:         scope.AccountID,
		ProjectID:         scope.ProjectID,
		RunID:             req.RunID,
		PlanID:            req.PlanID,
		NodeID:            req.NodeID,
		OperationID:       req.OperationID,
		InvocationID:      req.InvocationID,
		Provider:          req.Provider,
		Model:             req.Model,
		ProviderRequestID: req.ProviderRequestID,
		RawUsage:          req.RawUsage,
		RawCostDecimal:    req.RawCostDecimal,
		PriceVersion:      req.PriceVersion,
		PricingState:      entity.UsagePricingState(req.PricingState),
		AmountNanoUSD:     amount,
	}
}

func storedUsageFactToResponse(stored *entity.StoredUsageFact) response.AgentOSStoredUsageFact {
	var amount *int64

	if stored.Fact.AmountNanoUSD != nil {
		v := int64(*stored.Fact.AmountNanoUSD)
		amount = &v
	}

	return response.AgentOSStoredUsageFact{
		FactID:            stored.Fact.FactID,
		AccountID:         stored.Fact.AccountID,
		ProjectID:         stored.Fact.ProjectID,
		RunID:             stored.Fact.RunID,
		PlanID:            stored.Fact.PlanID,
		NodeID:            stored.Fact.NodeID,
		OperationID:       stored.Fact.OperationID,
		InvocationID:      stored.Fact.InvocationID,
		Provider:          stored.Fact.Provider,
		Model:             stored.Fact.Model,
		ProviderRequestID: stored.Fact.ProviderRequestID,
		RawUsage:          stored.Fact.RawUsage,
		RawCostDecimal:    stored.Fact.RawCostDecimal,
		PriceVersion:      stored.Fact.PriceVersion,
		PricingState:      string(stored.Fact.PricingState),
		AmountNanoUSD:     amount,
		RecordedAt:        stored.RecordedAt,
	}
}

func usageFactError(ctx *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, entity.ErrInvalidUsageFact), errors.Is(err, entity.ErrInvalidNanoUSD):
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	case errors.Is(err, entity.ErrUsageFactConflict):
		return errorResponse(ctx, http.StatusConflict, err.Error())
	case errors.Is(err, entity.ErrUsageFactNotFound):
		return errorResponse(ctx, http.StatusNotFound, err.Error())
	default:
		return errorResponse(ctx, http.StatusInternalServerError, "usage fact operation failed")
	}
}
