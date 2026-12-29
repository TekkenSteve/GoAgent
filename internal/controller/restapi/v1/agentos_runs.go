package v1

import (
	"errors"
	"net/http"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/gofiber/fiber/v2"
)

// @Summary     Start AgentOS run
// @Description Start a generic AgentOS run on the selected backend.
// @ID          agentos-start-run
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       request body request.AgentOSStart true "AgentOS run request"
// @Success     202 {object} agentos.RunStatus
// @Failure     400 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs [post]
// The run is started on its declared backend.
func (r *V1) startAgentOSRun(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	var req request.AgentOSStart
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid request body")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	// A native run carries what to do either as a message or as the backend's
	// own payload (a step queue or a team). The payload is not interpreted
	// here: the backend reads it and refuses what it cannot run, with an error
	// that names the accepted input.
	if isNativeAgentOSBackend(req.Backend) && req.UserMessage == "" && len(req.Input) == 0 {
		return errorResponse(ctx, http.StatusBadRequest, "user_message or a native input payload is required for the native backend")
	}

	principal, scope, authorized := r.tenantObjectFromRequest(ctx, req.ProjectID, agentoscore.ActionRunStart, "run", req.ProjectID)
	if !authorized {
		return nil
	}

	metadata, ok := r.enrichRunMetadata(ctx, principal, scope, &req)
	if !ok {
		return nil
	}

	spec := agentos.RunSpec{
		RunID:          req.RunID,
		ThreadID:       req.ThreadID,
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		AgentID:        req.AgentID,
		ModelRef:       req.ModelRef,
		SystemPrompt:   req.SystemPrompt,
		UserMessage:    req.UserMessage,
		IdempotencyKey: req.IdempotencyKey,
		RequestedAt:    req.RequestedAt,
		Metadata:       metadata,
		Backend:        req.Backend,
		Input:          req.Input,
		Environment:    req.Environment,
	}

	status, err := r.agentOSRuntime.Start(ctx.UserContext(), &spec)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusAccepted).JSON(status)
}

func (r *V1) enrichRunMetadata(
	ctx *fiber.Ctx,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	req *request.AgentOSStart,
) (map[string]string, bool) {
	metadata, ok := r.enrichRunMetadataWithMCP(ctx, principal, scope, req)
	if !ok {
		return nil, false
	}

	return r.enrichRunMetadataWithSkills(ctx, principal, scope, req.Backend.Name, metadata)
}

func (r *V1) enrichRunMetadataWithMCP(
	ctx *fiber.Ctx,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	req *request.AgentOSStart,
) (map[string]string, bool) {
	if req.MCPProfileID == "" {
		return req.Metadata, true
	}

	if r.mcpProfiles == nil {
		writeError(ctx, http.StatusNotFound, "agentos mcp hub catalog is not configured")

		return nil, false
	}

	profile, err := r.mcpProfiles.ResolveForRun(ctx.UserContext(), principal, scope, req.MCPProfileID, req.Backend.Name)
	if err != nil {
		status, msg := mcpProfileErrorStatus(err)
		writeError(ctx, status, msg)

		return nil, false
	}

	enriched, err := profile.InjectRunMetadata(req.Metadata)
	if err != nil {
		writeError(ctx, http.StatusInternalServerError, "failed to inject mcp profile metadata")

		return nil, false
	}

	return enriched, true
}

func (r *V1) enrichRunMetadataWithSkills(
	ctx *fiber.Ctx,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	backendName string,
	metadata map[string]string,
) (map[string]string, bool) {
	if r.skillHub == nil {
		return metadata, true
	}

	manifest, err := r.skillHub.ResolveManifest(ctx.UserContext(), principal, scope, backendName)
	if err != nil {
		writeError(ctx, http.StatusInternalServerError, "failed to resolve skill hub manifest")

		return nil, false
	}

	enriched, err := manifest.InjectRunMetadata(metadata)
	if err != nil {
		writeError(ctx, http.StatusInternalServerError, "failed to inject skill manifest metadata")

		return nil, false
	}

	return enriched, true
}

func isNativeAgentOSBackend(ref agentos.BackendRef) bool {
	return ref.Kind == agentos.BackendKindNative
}

// @Summary     Signal AgentOS run
// @Description Send business input such as user.message to an AgentOS run.
// @ID          agentos-signal-run
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       run_id path string true "Run ID"
// @Param       request body request.AgentOSSignal true "AgentOS signal"
// @Success     202
// @Failure     400 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs/{run_id}/signals [post]
// The signal is forwarded to the active run.
func (r *V1) signalAgentOSRun(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	var req request.AgentOSSignal
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid request body")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	principal, ref, ok := r.runActorFromRequest(ctx)
	if !ok {
		return nil
	}

	// The actor comes from the credential: an `act` claim when the token
	// delegates, the account otherwise. A caller-supplied actor would be an
	// audit trail anyone can write.
	signal := agentoscore.Signal{
		Type:           req.Type,
		IdempotencyKey: req.IdempotencyKey,
		ActorID:        principal.EffectiveActor(),
		Payload:        req.Payload,
		SentAt:         req.SentAt,
	}

	err := r.agentOSRuntime.Signal(ctx.UserContext(), ref, &signal)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.SendStatus(http.StatusAccepted)
}

// @Summary     Control AgentOS run
// @Description Send lifecycle control such as pause, resume, or cancel to an AgentOS run.
// @ID          agentos-control-run
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       run_id path string true "Run ID"
// @Param       request body request.AgentOSControl true "AgentOS control operation"
// @Success     202 {object} agentos.RunCommand
// @Failure     400 {object} response.Error
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs/{run_id}/control [post]
// The control intent is accepted durably and handed to the run's owner; the
// body is the command record its phases are tracked through.
func (r *V1) controlAgentOSRun(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	var req request.AgentOSControl
	if err := ctx.BodyParser(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, "invalid request body")
	}

	if err := r.v.Struct(&req); err != nil {
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	}

	principal, ref, ok := r.runActorFromRequest(ctx)
	if !ok {
		return nil
	}

	// As with signals, the actor is the credential's, not the caller's claim.
	control := agentoscore.ControlRequest{
		Operation:      req.Operation,
		IdempotencyKey: req.IdempotencyKey,
		RequestedAt:    req.RequestedAt,
		ActorID:        principal.EffectiveActor(),
		Metadata:       req.Metadata,
	}

	command, err := r.agentOSRuntime.Control(ctx.UserContext(), ref, &control)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusAccepted).JSON(command)
}

// @Summary     Get AgentOS run status
// @Description Query the current status of an AgentOS run.
// @ID          agentos-run-status
// @Tags        agentos
// @Accept      json
// @Produce     json
// @Param       run_id path string true "Run ID"
// @Success     200 {object} agentos.RunStatus
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs/{run_id}/status [get]
// The status aggregates run state and events.
func (r *V1) statusAgentOSRun(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	_, ref, ok := r.runActorFromRequest(ctx)
	if !ok {
		return nil
	}

	status, err := r.agentOSRuntime.Status(ctx.UserContext(), ref)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(status)
}

// @Summary     List AgentOS run dispatch attempts
// @Description One record per actual dispatch of the run, oldest first: the backend
// @Description called, and the state the platform proved for that dispatch
// @Description (dispatching / started / unknown / failed).
// @ID          agentos-list-run-attempts
// @Tags        agentos
// @Produce     json
// @Param       run_id path string true "Run ID"
// @Success     200 {array} agentos.RunAttempt
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs/{run_id}/attempts [get]
// Attempts are the durable dispatch record: which backend was actually
// called for this run, and what each dispatch provably produced.
func (r *V1) listAgentOSRunAttempts(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	_, ref, ok := r.runActorFromRequest(ctx)
	if !ok {
		return nil
	}

	attempts, err := r.agentOSRuntime.GetRunAttempts(ctx.UserContext(), ref)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(attempts)
}

// @Summary     List AgentOS run control commands
// @Description One record per stated control intent for the run, oldest
// @Description first — the operation, its current state (accepted / delivered /
// @Description effect_observed / unsupported / failed), and the phases' times.
// @ID          agentos-list-run-commands
// @Tags        agentos
// @Produce     json
// @Param       run_id path string true "Run ID"
// @Success     200 {array} agentos.RunCommand
// @Failure     404 {object} response.Error
// @Failure     500 {object} response.Error
// @Router      /agentos/runs/{run_id}/commands [get]
// Commands are the durable control-intent record: what was asked of this
// run, and what each ask provably produced.
func (r *V1) listAgentOSRunCommands(ctx *fiber.Ctx) error {
	if r.agentOSRuntime == nil {
		return errorResponse(ctx, http.StatusNotFound, "agentos runtime is not configured")
	}

	_, ref, ok := r.runActorFromRequest(ctx)
	if !ok {
		return nil
	}

	commands, err := r.agentOSRuntime.GetRunCommands(ctx.UserContext(), ref)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(commands)
}

func agentOSError(ctx *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, agentoscore.ErrInvalidRunSpec),
		errors.Is(err, agentoscore.ErrInvalidEnvironment),
		errors.Is(err, agentoscore.ErrInvalidBackendRef),
		errors.Is(err, agentoscore.ErrInvalidSignal),
		errors.Is(err, agentoscore.ErrInvalidControlOperation),
		errors.Is(err, agentoscore.ErrInvalidStreamScope),
		errors.Is(err, agentoscore.ErrInvalidPlanScope),
		errors.Is(err, agentoscore.ErrInvalidRunPlan),
		errors.Is(err, agentoscore.ErrInvalidArtifact),
		errors.Is(err, agentoscore.ErrInvalidExpression),
		errors.Is(err, agentoscore.ErrInvalidPlanEvent),
		errors.Is(err, agentoscore.ErrInvalidResourceRef),
		errors.Is(err, agentoscore.ErrInvalidProcess),
		errors.Is(err, agentoscore.ErrInvalidProcessScope),
		errors.Is(err, agentoscore.ErrInvalidLedgerEntry),
		errors.Is(err, agentoscore.ErrInvalidLedgerScope),
		errors.Is(err, agentoscore.ErrInvalidGovernedAction),
		errors.Is(err, agentoscore.ErrInvalidGovernedActionScope),
		errors.Is(err, agentoscore.ErrInvalidWorkset),
		errors.Is(err, agentoscore.ErrInvalidWorksetScope):
		return errorResponse(ctx, http.StatusBadRequest, err.Error())
	case errors.Is(err, agentoscore.ErrAttemptDispatchUnknown):
		// The dispatch's outcome is unresolved — re-sending it is exactly
		// what the platform refuses to do blind, and the caller must know
		// that rather than read a generic failure as "not started".
		return errorResponse(ctx, http.StatusConflict, err.Error())
	case errors.Is(err, agentoscore.ErrBackendNotFound),
		errors.Is(err, agentoscore.ErrRunRouteNotFound),
		errors.Is(err, agentoscore.ErrPlanRouteNotFound),
		errors.Is(err, agentoscore.ErrCapabilityNotFound),
		errors.Is(err, agentoscore.ErrArtifactNotFound):
		return errorResponse(ctx, http.StatusNotFound, err.Error())
	case errors.Is(err, agentoscore.ErrForbidden):
		return errorResponse(ctx, http.StatusForbidden, err.Error())
	case errors.Is(err, agentoscore.ErrUnauthenticated):
		return errorResponse(ctx, http.StatusUnauthorized, err.Error())
	case errors.Is(err, agentoscore.ErrUnsupportedByBackend):
		// A capability fact, not a failure: the request is valid, the backend
		// owning the run never claimed this operation.
		return errorResponse(ctx, http.StatusNotImplemented, err.Error())
	default:
		return errorResponse(ctx, http.StatusInternalServerError, err.Error())
	}
}
