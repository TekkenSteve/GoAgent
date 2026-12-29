package authz

import (
	"context"
	"fmt"
	"strings"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// OpenFGAAuthorizer evaluates agentoscore.AuthorizeRequest decisions against
// OpenFGA while preserving GoAgent's fail-closed account-boundary invariant.
type OpenFGAAuthorizer struct {
	client RelationStore
}

// NewOpenFGAAuthorizer builds an OpenFGAAuthorizer backed by OpenFGAClient.
func NewOpenFGAAuthorizer(cfg *OpenFGAConfig) (*OpenFGAAuthorizer, error) {
	client, err := NewOpenFGAClient(cfg)
	if err != nil {
		return nil, err
	}

	return NewOpenFGAAuthorizerWithClient(client)
}

// NewOpenFGAAuthorizerWithClient wraps an existing RelationStore (useful for tests
// or sharing a single OpenFGAClient across authorization and P3 hub tuple writers).
func NewOpenFGAAuthorizerWithClient(client RelationStore) (*OpenFGAAuthorizer, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: openfga client is required", ErrInvalidAuthzConfig)
	}

	return &OpenFGAAuthorizer{client: client}, nil
}

// Client exposes the underlying RelationStore for tuple writes and ListObjects queries.
func (a *OpenFGAAuthorizer) Client() RelationStore {
	return a.client
}

// Authorize decides whether request.Principal may perform request.Action on request.Object.
//
// It enforces two layers of defense:
//  1. Tenant-owned kinds must match request.Principal.AccountID before any remote call.
//  2. The mapped (user, relation, object) tuple must evaluate to allowed=true in OpenFGA.
//
// Any unknown kind/action denies with ErrForbidden; any OpenFGA transport or protocol
// error returns ErrAuthorizationEngineUnavailable (which REST handlers map to HTTP 503).
func (a *OpenFGAAuthorizer) Authorize(ctx context.Context, request *agentoscore.AuthorizeRequest) error {
	if request == nil {
		return fmt.Errorf("%w: authorization request is required", agentoscore.ErrInvalidAuthorizationRequest)
	}

	if err := request.Validate(); err != nil {
		return err
	}

	if requiresSameAccount(request.Object.Kind) && !request.Object.Tenant.OwnedBy(request.Principal.AccountID) {
		return fmt.Errorf(
			"%w: account %q cannot %s %s",
			agentoscore.ErrForbidden,
			request.Principal.AccountID,
			request.Action,
			request.Object,
		)
	}

	tuple, err := ResolveTuple(request)
	if err != nil {
		return err
	}

	allowed, err := a.client.Check(ctx, tuple)
	if err != nil {
		return err
	}

	if !allowed {
		return fmt.Errorf(
			"%w: principal %q cannot %s %s",
			agentoscore.ErrForbidden,
			request.Principal.EffectiveActor(),
			request.Action,
			request.Object,
		)
	}

	return nil
}

// ProjectObjectID builds the tenant-safe OpenFGA project object identifier
// ("project:<account_id>/<project_id>") so distinct accounts can reuse the same
// project slug without colliding.
func ProjectObjectID(scope agentoscore.TenantScope) string {
	return "project:" + strings.TrimSpace(scope.AccountID) + "/" + strings.TrimSpace(scope.ProjectID)
}

// UserSubject renders the OpenFGA subject identifier for an authenticated principal.
func UserSubject(principal agentoscore.Principal) string {
	return "user:" + strings.TrimSpace(principal.EffectiveActor())
}

// ResolveTuple translates a GoAgent AuthorizeRequest into an OpenFGA Tuple
// matching deploy/openfga/model.fga. Unmapped object kinds or actions fail closed.
func ResolveTuple(request *agentoscore.AuthorizeRequest) (Tuple, error) {
	if request == nil {
		return Tuple{}, fmt.Errorf("%w: authorization request is required", agentoscore.ErrInvalidAuthorizationRequest)
	}

	if err := request.Validate(); err != nil {
		return Tuple{}, err
	}

	user := UserSubject(request.Principal)
	kind := strings.TrimSpace(request.Object.Kind)

	if isProjectScopedKind(kind) {
		relation, ok := projectRelationForAction(request.Action)
		if !ok {
			return Tuple{}, fmt.Errorf("%w: unmapped project action %q", agentoscore.ErrForbidden, request.Action)
		}

		return Tuple{
			User:     user,
			Relation: relation,
			Object:   ProjectObjectID(request.Object.Tenant),
		}, nil
	}

	relation, ok := hubRelationForKindAndAction(kind, request.Action)
	if !ok {
		return Tuple{}, fmt.Errorf("%w: unmapped authorization target %q for action %q", agentoscore.ErrForbidden, kind, request.Action)
	}

	return Tuple{
		User:     user,
		Relation: relation,
		Object:   kind + ":" + strings.TrimSpace(request.Object.ID),
	}, nil
}

func requiresSameAccount(kind string) bool {
	switch strings.TrimSpace(kind) {
	case "system", "skill_package":
		return false
	default:
		return true
	}
}

func isProjectScopedKind(kind string) bool {
	switch kind {
	case "project", "run", "plan", "process", "resource", "ledger", "usage_fact", "action", "governed_action", "workset":
		return true
	default:
		return false
	}
}

func projectRelationForAction(action agentoscore.Action) (string, bool) {
	switch action {
	case agentoscore.ActionRunRead,
		agentoscore.ActionPlanRead,
		agentoscore.ActionProcessRead,
		agentoscore.ActionWorksetRead,
		agentoscore.ActionLedgerRead,
		agentoscore.ActionActionRead:
		return "viewer", true
	case agentoscore.ActionRunStart,
		agentoscore.ActionRunSignal,
		agentoscore.ActionRunControl,
		agentoscore.ActionPlanControl,
		agentoscore.ActionProcessWrite,
		agentoscore.ActionWorksetWrite,
		agentoscore.ActionLedgerWrite,
		agentoscore.ActionActionWrite,
		agentoscore.ActionToolExecute:
		return "operator", true
	case agentoscore.ActionActionApprove:
		return "approver", true
	default:
		return "", false
	}
}

func hubRelationForKindAndAction(kind string, action agentoscore.Action) (string, bool) {
	switch kind {
	case "skill_package":
		return skillRelationForAction(action)
	case "mcp_profile":
		return mcpRelationForAction(action)
	case "im_binding":
		return imBindingRelationForAction(action)
	case "account":
		return accountRelationForAction(action)
	case "system":
		return systemRelationForAction(action)
	default:
		return "", false
	}
}

func skillRelationForAction(action agentoscore.Action) (string, bool) {
	switch string(action) {
	case "skill:read":
		return "viewer", true
	case "skill:write", "skill:publish":
		return "editor", true
	case "skill:assign":
		return "assignable", true
	default:
		return "", false
	}
}

func mcpRelationForAction(action agentoscore.Action) (string, bool) {
	switch string(action) {
	case "mcp:read", "mcp:use":
		return "usable_by", true
	case "mcp:write", "mcp:manage":
		return "admin", true
	default:
		return "", false
	}
}

func imBindingRelationForAction(action agentoscore.Action) (string, bool) {
	switch string(action) {
	case "channel:read", "channel:invoke":
		return "invoker", true
	case "channel:approve":
		return "approver", true
	case "channel:write", "channel:manage":
		return "admin", true
	default:
		return "", false
	}
}

func accountRelationForAction(action agentoscore.Action) (string, bool) {
	switch string(action) {
	case "account:read":
		return "member", true
	case "account:approve":
		return "approver", true
	case "account:write", "account:manage":
		return "admin", true
	default:
		return "", false
	}
}

func systemRelationForAction(action agentoscore.Action) (string, bool) {
	switch string(action) {
	case "system:read":
		return "member", true
	case "system:write", "system:manage":
		return "admin", true
	default:
		return "", false
	}
}

// Ensure OpenFGAAuthorizer satisfies the core port at compile time.
var _ agentoscore.Authorizer = (*OpenFGAAuthorizer)(nil)
