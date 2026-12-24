package v1

import (
	"net/http"
	"reflect"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/request"
	"github.com/gofiber/fiber/v2"
)

func (r *V1) withProcessRef(ctx *fiber.Ctx, fn func(agentosprocess.Ref) error) error {
	var req request.AgentOSProcessRef

	return withPlatformRef(r, ctx, "process scope", agentoscore.ActionProcessRead, "process", &req, func(tenant agentoscore.TenantScope) error {
		return fn(agentosprocess.Ref{
			ProcessID: ctx.Params("process_id"),
			AccountID: tenant.AccountID,
			ProjectID: tenant.ProjectID,
		})
	})
}

// withActionRef resolves one action reference under the action the caller
// names: reading a projection and moving one through its lifecycle are
// different authorities, so the wrapper never guesses a default.
func (r *V1) withActionRef(ctx *fiber.Ctx, action agentoscore.Action, fn func(agentosprocess.ActionRef) error) error {
	var req request.AgentOSActionRef

	return withPlatformRef(r, ctx, "action scope", action, "action", &req, func(tenant agentoscore.TenantScope) error {
		return fn(agentosprocess.ActionRef{
			ActionID:  ctx.Params("action_id"),
			AccountID: tenant.AccountID,
			ProjectID: tenant.ProjectID,
		})
	})
}

// withAgentOSActionTransition decodes one lifecycle-transition body and runs
// it under the transition's own authority.
func withAgentOSActionTransition[T any](
	r *V1,
	ctx *fiber.Ctx,
	action agentoscore.Action,
	fn func(agentosprocess.ActionRef, *T) (agentosprocess.GovernedActionStatus, error),
) error {
	return r.withActionRef(ctx, action, func(ref agentosprocess.ActionRef) error {
		var body T
		if err := ctx.BodyParser(&body); err != nil {
			return errorResponse(ctx, http.StatusBadRequest, "invalid request body")
		}

		status, err := fn(ref, &body)
		if err != nil {
			return agentOSError(ctx, err)
		}

		return ctx.Status(http.StatusOK).JSON(status)
	})
}

func (r *V1) withWorksetRef(ctx *fiber.Ctx, fn func(agentosprocess.WorksetRef) error) error {
	var req request.AgentOSWorksetRef

	return withPlatformRef(r, ctx, "workset scope", agentoscore.ActionWorksetRead, "workset", &req, func(tenant agentoscore.TenantScope) error {
		return fn(agentosprocess.WorksetRef{
			WorksetID: ctx.Params("workset_id"),
			AccountID: tenant.AccountID,
			ProjectID: tenant.ProjectID,
		})
	})
}

func withPlatformQueryScope[T any, PT interface {
	*T
	projectScopedQuery
}](r *V1, ctx *fiber.Ctx, scopeName string, action agentoscore.Action, objectKind string, fn func(T, agentoscore.TenantScope) (any, error)) error {
	var req T

	return withRuntimeQueryScope[T, PT](r, ctx, scopeName, action, objectKind, r.platformRuntime != nil,
		"agentos platform runtime is not configured", PT(&req), fn)
}

func withPlatformListScope[T processPlatformScopeRequest, PT interface {
	*T
	projectScopedQuery
}](r *V1, ctx *fiber.Ctx, scopeName string, action agentoscore.Action, objectKind string, req *T, fn func(*processPlatformSelector) (any, error)) error {
	tenant, ok := parseRuntimeScopedQuery(r, ctx, scopeName, action, objectKind, r.platformRuntime != nil, "agentos platform runtime is not configured", PT(req))
	if !ok {
		return nil
	}

	result, err := fn(newProcessPlatformSelector(*req, tenant))
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(result)
}

func agentOSResourceRef(accountID, projectID string, kind agentosprocess.ResourceKind, resourceID string) agentosprocess.ResourceRef {
	if kind == "" && resourceID == "" {
		return agentosprocess.ResourceRef{}
	}

	return agentosprocess.ResourceRef{
		Kind:       kind,
		ResourceID: resourceID,
		AccountID:  accountID,
		ProjectID:  projectID,
	}
}

func agentOSProcessListResourceRef(accountID, projectID string, kind agentosprocess.ResourceKind, resourceID string) agentosprocess.ResourceRef {
	if resourceID == "" {
		return agentosprocess.ResourceRef{}
	}

	return agentOSResourceRef(accountID, projectID, kind, resourceID)
}

func withPlatformRef[T any, PT interface {
	*T
	projectScopedQuery
}](r *V1, ctx *fiber.Ctx, scopeName string, action agentoscore.Action, objectKind string, req *T, fn func(agentoscore.TenantScope) error) error {
	tenant, ok := parseRuntimeScopedQuery(r, ctx, scopeName, action, objectKind, r.platformRuntime != nil, "agentos platform runtime is not configured", PT(req))
	if !ok {
		return nil
	}

	if err := fn(tenant); err != nil {
		return agentOSError(ctx, err)
	}

	return nil
}

func withRuntimeQueryScope[T any, PT interface {
	*T
	projectScopedQuery
}](r *V1, ctx *fiber.Ctx, scopeName string, action agentoscore.Action, objectKind string, runtimeConfigured bool, runtimeMessage string, req PT, fn func(T, agentoscore.TenantScope) (any, error)) error {
	tenant, ok := parseRuntimeScopedQuery(r, ctx, scopeName, action, objectKind, runtimeConfigured, runtimeMessage, req)
	if !ok {
		return nil
	}

	result, err := fn(*req, tenant)
	if err != nil {
		return agentOSError(ctx, err)
	}

	return ctx.Status(http.StatusOK).JSON(result)
}

// parseRuntimeScopedQuery parses a runtime-scoped query and authorizes the
// (authenticated account, requested project) pair it names.
//
// It reports ok=false when it has already written the response. That signal is
// a bool rather than an error because writing a response yields a nil error, so
// an error-returning check would let a handler carry on into the runtime with a
// half-built scope.
func parseRuntimeScopedQuery(
	r *V1,
	ctx *fiber.Ctx,
	scopeName string,
	action agentoscore.Action,
	objectKind string,
	runtimeConfigured bool,
	runtimeMessage string,
	req projectScopedQuery,
) (agentoscore.TenantScope, bool) {
	if !runtimeConfigured {
		writeError(ctx, http.StatusNotFound, runtimeMessage)

		return agentoscore.TenantScope{}, false
	}

	if err := ctx.QueryParser(req); err != nil {
		writeError(ctx, http.StatusBadRequest, "invalid "+scopeName)

		return agentoscore.TenantScope{}, false
	}

	if err := validateRESTQuery(r, req); err != nil {
		writeError(ctx, http.StatusBadRequest, err.Error())

		return agentoscore.TenantScope{}, false
	}

	return r.tenantFromRequest(ctx, req.GetProjectID(), action, objectKind)
}

// projectScopedQuery is a query DTO that names the project it scopes itself to.
// The account is not part of it: it comes from the credential.
type projectScopedQuery interface {
	GetProjectID() string
}

func validateRESTQuery(r *V1, req any) error {
	if validator, ok := req.(restQueryValidator); ok {
		return validator.Validate()
	}

	if target := queryValue(req); target.IsValid() && target.CanInterface() {
		if validator, ok := target.Interface().(restQueryValidator); ok {
			return validator.Validate()
		}
	}

	return r.v.Struct(req)
}

func queryValue(req any) reflect.Value {
	value := reflect.ValueOf(req)
	if value.Kind() == reflect.Pointer && !value.IsNil() {
		return value.Elem()
	}

	return value
}

type processPlatformSelector struct {
	accountID    string
	projectID    string
	processID    string
	resourceKind agentosprocess.ResourceKind
	resourceID   string
	limit        int
}

type processPlatformScopeRequest interface {
	request.AgentOSLedgerScope | request.AgentOSActionScope | request.AgentOSWorksetScope
}

func newProcessPlatformSelector[T processPlatformScopeRequest](req T, tenant agentoscore.TenantScope) *processPlatformSelector {
	switch scope := any(req).(type) {
	case request.AgentOSLedgerScope:
		return &processPlatformSelector{
			accountID:    tenant.AccountID,
			projectID:    scope.ProjectID,
			processID:    scope.ProcessID,
			resourceKind: scope.ResourceKind,
			resourceID:   scope.ResourceID,
			limit:        scope.Limit,
		}
	case request.AgentOSActionScope:
		return &processPlatformSelector{
			accountID:    tenant.AccountID,
			projectID:    scope.ProjectID,
			processID:    scope.ProcessID,
			resourceKind: scope.ResourceKind,
			resourceID:   scope.ResourceID,
			limit:        scope.Limit,
		}
	case request.AgentOSWorksetScope:
		return &processPlatformSelector{
			accountID:    tenant.AccountID,
			projectID:    scope.ProjectID,
			processID:    scope.ProcessID,
			resourceKind: scope.ResourceKind,
			resourceID:   scope.ResourceID,
			limit:        scope.Limit,
		}
	default:
		return &processPlatformSelector{}
	}
}

func (s *processPlatformSelector) ledgerScope(kind agentosprocess.LedgerEntryKind, afterSequence int64) *agentosprocess.LedgerScope {
	scope := agentosprocess.LedgerScope{
		Kind:          kind,
		AfterSequence: afterSequence,
	}
	s.apply(&scope.AccountID, &scope.ProjectID, &scope.ProcessID, &scope.Resource, &scope.Limit)

	return &scope
}

func (s *processPlatformSelector) actionScope(kind agentosprocess.ActionKind, lifecycleState string) *agentosprocess.ActionScope {
	scope := agentosprocess.ActionScope{
		Kind:           kind,
		LifecycleState: lifecycleState,
	}
	s.apply(&scope.AccountID, &scope.ProjectID, &scope.ProcessID, &scope.Resource, &scope.Limit)

	return &scope
}

func (s *processPlatformSelector) worksetScope(kind agentosprocess.WorksetKind, lifecycleState string) *agentosprocess.WorksetScope {
	scope := agentosprocess.WorksetScope{
		Kind:           kind,
		LifecycleState: lifecycleState,
	}
	s.apply(&scope.AccountID, &scope.ProjectID, &scope.ProcessID, &scope.Resource, &scope.Limit)

	return &scope
}

func (s *processPlatformSelector) apply(accountID, projectID, processID *string, resource *agentosprocess.ResourceRef, limit *int) {
	*accountID = s.accountID
	*projectID = s.projectID
	*processID = s.processID
	*resource = s.resourceRef()
	*limit = s.limit
}

func (s *processPlatformSelector) resourceRef() agentosprocess.ResourceRef {
	return agentOSResourceRef(s.accountID, s.projectID, s.resourceKind, s.resourceID)
}
