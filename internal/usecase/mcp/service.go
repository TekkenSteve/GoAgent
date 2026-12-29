// Package mcp implements the control-plane MCP Hub profile management,
// run-dispatch resolution, OpenFGA relationship synchronization, and
// GovernedAction approval gating for high-risk MCP tools.
package mcp

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
)

const (
	_defaultApprovalTimeoutSeconds int64 = 1800
	_mcpActionKindPrefix                 = "mcp.tool."
)

// ProfileStore is the persistence port satisfied by internal/repo/persistent.MCPProfileRepo.
type ProfileStore interface {
	UpsertMCPProfile(ctx context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error)
	GetMCPProfile(ctx context.Context, accountID, projectID, profileID string) (entity.MCPProfile, error)
	ListMCPProfiles(ctx context.Context, filter entity.MCPProfileListFilter) ([]entity.MCPProfile, error)
	DeleteMCPProfile(ctx context.Context, accountID, projectID, profileID string) error
}

// GovernedActionRequester is the narrow governance port used when an MCP tool
// evaluation triggers a GoAgent GovernedAction approval request.
type GovernedActionRequester interface {
	RequestAction(ctx context.Context, spec *agentosprocess.GovernedActionSpec) (agentosprocess.GovernedActionStatus, error)
}

// Option customizes optional integrations on Service.
type Option func(*Service)

// WithRelationStore enables automatic OpenFGA tuple synchronization when MCP
// profiles are created/updated/deleted and optional backend usable_by checks.
func WithRelationStore(store authz.RelationStore) Option {
	return func(s *Service) {
		s.relations = store
	}
}

// WithAuthorizer checks principal-level mcp:use authorization during run dispatch.
func WithAuthorizer(authorizer agentoscore.Authorizer) Option {
	return func(s *Service) {
		s.authorizer = authorizer
	}
}

// WithGovernance attaches the GovernedAction requester so EvaluateToolCall can
// automatically open a waiting_approval action for destructive MCP tools.
func WithGovernance(gov GovernedActionRequester) Option {
	return func(s *Service) {
		s.governance = gov
	}
}

// Service manages MCP profile bindings and high-risk tool governance.
type Service struct {
	store      ProfileStore
	relations  authz.RelationStore
	authorizer agentoscore.Authorizer
	governance GovernedActionRequester
}

// NewService constructs the MCP Hub control-plane service.
func NewService(store ProfileStore, options ...Option) *Service {
	s := &Service{store: store}

	for _, opt := range options {
		if opt != nil {
			opt(s)
		}
	}

	return s
}

// Upsert validates, persists, and (when OpenFGA is active) links the MCP profile
// to its owning account and tenant-safe project in the relationship store.
func (s *Service) Upsert(ctx context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error) {
	if profile == nil {
		return entity.MCPProfile{}, fmt.Errorf("%w: profile is required", entity.ErrInvalidMCPProfile)
	}

	if err := profile.Validate(); err != nil {
		return entity.MCPProfile{}, err
	}

	saved, err := s.store.UpsertMCPProfile(ctx, profile)
	if err != nil {
		return entity.MCPProfile{}, err
	}

	if s.relations != nil {
		scope := agentoscore.TenantScope{AccountID: saved.AccountID, ProjectID: saved.ProjectID}
		tuples := mcpOwnershipTuples(scope, saved.ProfileID)

		if err := s.relations.WriteTuples(ctx, tuples, nil); err != nil {
			return entity.MCPProfile{}, fmt.Errorf("sync mcp profile openfga tuples: %w", err)
		}
	}

	return saved, nil
}

// Get fetches one tenant-scoped MCP profile.
func (s *Service) Get(ctx context.Context, accountID, projectID, profileID string) (entity.MCPProfile, error) {
	if strings.TrimSpace(profileID) == "" {
		return entity.MCPProfile{}, fmt.Errorf("%w: profile_id is required", entity.ErrInvalidMCPProfile)
	}

	return s.store.GetMCPProfile(ctx, strings.TrimSpace(accountID), strings.TrimSpace(projectID), strings.TrimSpace(profileID))
}

// List returns tenant-scoped MCP profiles ordered by name.
func (s *Service) List(ctx context.Context, filter entity.MCPProfileListFilter) ([]entity.MCPProfile, error) {
	return s.store.ListMCPProfiles(ctx, entity.MCPProfileListFilter{
		AccountID:   strings.TrimSpace(filter.AccountID),
		ProjectID:   strings.TrimSpace(filter.ProjectID),
		OnlyEnabled: filter.OnlyEnabled,
	})
}

// Delete removes one tenant-scoped MCP profile and cleans up its OpenFGA links.
func (s *Service) Delete(ctx context.Context, accountID, projectID, profileID string) error {
	accountID = strings.TrimSpace(accountID)
	projectID = strings.TrimSpace(projectID)
	profileID = strings.TrimSpace(profileID)

	if profileID == "" {
		return fmt.Errorf("%w: profile_id is required", entity.ErrInvalidMCPProfile)
	}

	if err := s.store.DeleteMCPProfile(ctx, accountID, projectID, profileID); err != nil {
		return err
	}

	if s.relations != nil {
		scope := agentoscore.TenantScope{AccountID: accountID, ProjectID: projectID}
		tuples := mcpOwnershipTuples(scope, profileID)

		if err := s.relations.WriteTuples(ctx, nil, tuples); err != nil {
			return fmt.Errorf("remove mcp profile openfga tuples: %w", err)
		}
	}

	return nil
}

// ResolveForRun loads an enabled MCP profile for a run dispatch and verifies
// authorization for the calling principal (and backend when OpenFGA is active).
func (s *Service) ResolveForRun(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	profileID string,
	backendName string,
) (entity.MCPProfile, error) {
	profile, err := s.Get(ctx, scope.AccountID, scope.ProjectID, profileID)
	if err != nil {
		return entity.MCPProfile{}, err
	}

	if !profile.Enabled {
		return entity.MCPProfile{}, fmt.Errorf("%w: %s", entity.ErrMCPProfileDisabled, profile.ProfileID)
	}

	if err := s.authorizeRunAccess(ctx, principal, scope, profile.ProfileID, backendName); err != nil {
		return entity.MCPProfile{}, err
	}

	return profile, nil
}

func (s *Service) authorizeRunAccess(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	profileID string,
	backendName string,
) error {
	if s.authorizer != nil {
		obj, err := agentoscore.NewObjectRef("mcp_profile", profileID, scope)
		if err != nil {
			return err
		}

		return s.authorizer.Authorize(ctx, &agentoscore.AuthorizeRequest{
			Principal: principal,
			Action:    "mcp:use",
			Object:    obj,
		})
	}

	if s.relations == nil || strings.TrimSpace(backendName) == "" {
		return nil
	}

	allowed, err := s.relations.Check(ctx, authz.Tuple{
		User:     "agent_backend:" + strings.TrimSpace(backendName),
		Relation: "usable_by",
		Object:   "mcp_profile:" + profileID,
	})
	if err != nil {
		return err
	}

	if !allowed {
		return fmt.Errorf("%w: backend %q cannot use mcp_profile %q", agentoscore.ErrForbidden, backendName, profileID)
	}

	return nil
}

// ToolEvaluationRequest describes an MCP tool invocation to check against a profile.
type ToolEvaluationRequest struct {
	ProfileID              string
	ToolName               string
	RunID                  string
	ProcessID              string
	ActionID               string
	IdempotencyKey         string
	Intent                 string
	ApprovalTimeoutSeconds int64
	RequestApproval        bool
}

// ToolEvaluationDecision reports whether the tool call is permitted, whether it
// requires GoAgent human approval, and (when requested) the created GovernedAction.
type ToolEvaluationDecision struct {
	ProfileID        string                               `json:"profile_id"`
	ToolName         string                               `json:"tool_name"`
	Allowed          bool                                 `json:"allowed"`
	RequiresApproval bool                                 `json:"requires_approval"`
	Reason           string                               `json:"reason,omitempty"`
	GovernedAction   *agentosprocess.GovernedActionStatus `json:"governed_action,omitempty"`
}

// EvaluateToolCall checks toolName against the profile's allowlist and
// approval_required_tools list. When RequiresApproval is true and
// req.RequestApproval is set (with governance wired), it files a GoAgent
// GovernedAction so operators can approve or reject the call via API/IM.
func (s *Service) EvaluateToolCall(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	req *ToolEvaluationRequest,
) (ToolEvaluationDecision, error) {
	if req == nil || strings.TrimSpace(req.ToolName) == "" {
		return ToolEvaluationDecision{}, fmt.Errorf("%w: tool_name is required", entity.ErrInvalidMCPProfile)
	}

	profile, err := s.Get(ctx, scope.AccountID, scope.ProjectID, req.ProfileID)
	if err != nil {
		return ToolEvaluationDecision{}, err
	}

	if !profile.Enabled {
		return ToolEvaluationDecision{}, fmt.Errorf("%w: %s", entity.ErrMCPProfileDisabled, profile.ProfileID)
	}

	toolName := strings.TrimSpace(req.ToolName)

	decision := ToolEvaluationDecision{
		ProfileID: profile.ProfileID,
		ToolName:  toolName,
	}

	if !profile.AllowsTool(toolName) {
		decision.Allowed = false
		decision.Reason = "tool is not permitted by mcp profile allowlist"

		return decision, nil
	}

	decision.Allowed = true
	decision.RequiresApproval = profile.RequiresApproval(toolName)

	if !decision.RequiresApproval {
		decision.Reason = "allowed by mcp profile without approval"

		return decision, nil
	}

	decision.Reason = "high-risk mcp tool requires governed action approval"

	if !req.RequestApproval {
		return decision, nil
	}

	if s.governance == nil {
		return decision, fmt.Errorf("%w: governance runtime is not configured for approval requests", errors.ErrUnsupported)
	}

	status, err := s.requestToolApproval(ctx, principal, scope, &profile, req, toolName)
	if err != nil {
		return ToolEvaluationDecision{}, err
	}

	decision.GovernedAction = &status

	return decision, nil
}

func (s *Service) requestToolApproval(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	profile *entity.MCPProfile,
	req *ToolEvaluationRequest,
	toolName string,
) (agentosprocess.GovernedActionStatus, error) {
	actionID := strings.TrimSpace(req.ActionID)
	if actionID == "" {
		actionID = fmt.Sprintf("mcp-%s-%d", profile.ProfileID, time.Now().UTC().UnixNano())
	}

	idempotencyKey := strings.TrimSpace(req.IdempotencyKey)
	if idempotencyKey == "" {
		idempotencyKey = actionID
	}

	timeout := req.ApprovalTimeoutSeconds
	if timeout <= 0 {
		timeout = _defaultApprovalTimeoutSeconds
	}

	intent := strings.TrimSpace(req.Intent)
	if intent == "" {
		intent = fmt.Sprintf("Execute MCP tool %q via profile %q (%s)", toolName, profile.ProfileID, profile.GatewayKind)
	}

	metadata := map[string]string{
		entity.MCPMetaProfileID:       profile.ProfileID,
		entity.MCPMetaGatewayKind:     string(profile.GatewayKind),
		entity.MCPMetaGatewayEndpoint: profile.GatewayEndpoint,
		"agentos.mcp.tool_name":       toolName,
	}

	if strings.TrimSpace(req.RunID) != "" {
		metadata["agentos.run_id"] = strings.TrimSpace(req.RunID)
	}

	spec := agentosprocess.GovernedActionSpec{
		ActionID:               actionID,
		IdempotencyKey:         idempotencyKey,
		AccountID:              scope.AccountID,
		ProjectID:              scope.ProjectID,
		ProcessID:              strings.TrimSpace(req.ProcessID),
		Kind:                   agentosprocess.ActionKind(_mcpActionKindPrefix + toolName),
		Intent:                 intent,
		RequestedBy:            agentosprocess.ActorRef{Kind: "principal", ActorID: principal.EffectiveActor()},
		RequestedAt:            time.Now().UTC(),
		ApprovalRequired:       true,
		ApprovalTimeoutSeconds: timeout,
		Risk: agentosprocess.ActionRiskAssessment{
			Level:      agentosprocess.ActionRiskHigh,
			Reason:     fmt.Sprintf("MCP tool %q is flagged in profile %q approval_required_tools", toolName, profile.ProfileID),
			AssessedAt: time.Now().UTC(),
		},
		Metadata: metadata,
	}

	return s.governance.RequestAction(ctx, &spec)
}

func mcpOwnershipTuples(scope agentoscore.TenantScope, profileID string) []authz.Tuple {
	obj := "mcp_profile:" + strings.TrimSpace(profileID)

	return []authz.Tuple{
		{User: "account:" + strings.TrimSpace(scope.AccountID), Relation: "account", Object: obj},
		{User: authz.ProjectObjectID(scope), Relation: "project", Object: obj},
	}
}
