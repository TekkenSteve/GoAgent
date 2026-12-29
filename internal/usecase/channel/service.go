// Package channel implements GoAgent's IM Center governance plane:
//   - Bot instance & fine-grained group/DM binding management (Koishi+Satori / octop-gateway),
//   - Fail-closed OpenFGA + allowlist authorization on every inbound message and approval card,
//   - Per-instance RPM rate limiting (pluggable in-memory or Valkey/Redis),
//   - Automatic thread linking, Run/Signal dispatch with MCP + Skill Hub enrichment, and
//   - Append-only immutable audit trails and decision monitoring summaries.
package channel

import (
	"context"
	"fmt"
	"strings"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
)

// Store is the Postgres persistence port implemented by internal/repo/persistent.ChannelRepo.
type Store interface {
	UpsertChannelInstance(ctx context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error)
	GetChannelInstance(ctx context.Context, accountID, instanceID string) (entity.ChannelInstance, error)
	ListChannelInstances(ctx context.Context, accountID, projectID string) ([]entity.ChannelInstance, error)
	UpsertChannelBinding(ctx context.Context, binding *entity.ChannelBinding) (entity.ChannelBinding, error)
	GetChannelBinding(ctx context.Context, accountID, bindingID string) (entity.ChannelBinding, error)
	ListChannelBindings(ctx context.Context, accountID, projectID, instanceID string) ([]entity.ChannelBinding, error)
	MatchChannelBindings(ctx context.Context, accountID, instanceID, chatScope, externalChatID string) ([]entity.ChannelBinding, error)
	DeleteChannelBinding(ctx context.Context, accountID, projectID, bindingID string) error
	GetChannelThreadLink(ctx context.Context, accountID, instanceID, externalChatID, externalThreadID string) (entity.ChannelThreadLink, error)
	UpsertChannelThreadLink(ctx context.Context, link *entity.ChannelThreadLink) (entity.ChannelThreadLink, error)
	InsertChannelAuditEvent(ctx context.Context, evt *entity.ChannelAuditEvent) (entity.ChannelAuditEvent, error)
	ListChannelAuditEvents(ctx context.Context, accountID, projectID, decision, bindingID string, limit int) ([]entity.ChannelAuditEvent, error)
	CountChannelAuditEventsByDecision(ctx context.Context, accountID, projectID string) (map[string]int64, error)
}

// RunDispatcher is the narrow AgentOS run control port for dispatching IM messages.
type RunDispatcher interface {
	Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error)
	Signal(ctx context.Context, ref agentos.RunRef, signal *agentoscore.Signal) error
}

// ApprovalResolver is the narrow governance port for resolving IM approval card clicks.
type ApprovalResolver interface {
	ResolveActionApproval(ctx context.Context, ref agentosprocess.ActionRef, decision *agentosprocess.ActionApprovalDecision) (agentosprocess.GovernedActionStatus, error)
}

// MCPMetadataResolver enriches dispatched IM runs with bound MCP profile metadata.
type MCPMetadataResolver interface {
	ResolveForRun(ctx context.Context, principal agentoscore.Principal, scope agentoscore.TenantScope, profileID, backendName string) (entity.MCPProfile, error)
}

// SkillManifestResolver enriches dispatched IM runs with the effective 4-tier skill manifest.
type SkillManifestResolver interface {
	ResolveManifest(ctx context.Context, principal agentoscore.Principal, scope agentoscore.TenantScope, targetBackend string) (entity.ResolvedSkillManifest, error)
}

// RateLimiter enforces per-instance requests-per-minute limits.
type RateLimiter interface {
	Allow(ctx context.Context, key string, limitRPM int) (bool, error)
}

// Option customizes optional dependencies on Service.
type Option func(*Service)

// WithAuthorizer enforces OpenFGA/policy checks for channel:invoke and channel:approve.
func WithAuthorizer(authorizer agentoscore.Authorizer) Option {
	return func(s *Service) { s.authorizer = authorizer }
}

// WithRelationStore syncs im_binding -> project ownership tuples into OpenFGA.
func WithRelationStore(relations authz.RelationStore) Option {
	return func(s *Service) { s.relations = relations }
}

// WithRunDispatcher connects inbound IM messages to AgentOS runs and signals.
func WithRunDispatcher(rt RunDispatcher) Option {
	return func(s *Service) { s.runs = rt }
}

// WithApprovalResolver connects interactive IM approval cards to GovernedActions.
func WithApprovalResolver(resolver ApprovalResolver) Option {
	return func(s *Service) { s.approvals = resolver }
}

// WithMCPResolver injects bound MCP profile metadata into runs launched from IM.
func WithMCPResolver(resolver MCPMetadataResolver) Option {
	return func(s *Service) { s.mcp = resolver }
}

// WithSkillResolver injects 4-tier Skill Hub manifests into runs launched from IM.
func WithSkillResolver(resolver SkillManifestResolver) Option {
	return func(s *Service) { s.skills = resolver }
}

// WithRateLimiter overrides the default in-memory limiter (for example, with a
// shared Valkey/Redis limiter in multi-replica deployments).
func WithRateLimiter(limiter RateLimiter) Option {
	return func(s *Service) {
		if limiter != nil {
			s.limiter = limiter
		}
	}
}

// Service implements IM Center governance, routing, rate limiting, and audit trails.
type Service struct {
	store      Store
	authorizer agentoscore.Authorizer
	relations  authz.RelationStore
	runs       RunDispatcher
	approvals  ApprovalResolver
	mcp        MCPMetadataResolver
	skills     SkillManifestResolver
	limiter    RateLimiter
}

// NewService constructs the IM Center governance service.
func NewService(store Store, options ...Option) *Service {
	s := &Service{
		store:   store,
		limiter: NewMemoryRateLimiter(),
	}

	for _, opt := range options {
		if opt != nil {
			opt(s)
		}
	}

	return s
}

// UpsertInstance registers or updates an IM bot instance.
func (s *Service) UpsertInstance(ctx context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error) {
	if inst == nil {
		return entity.ChannelInstance{}, fmt.Errorf("%w: instance is required", entity.ErrInvalidChannel)
	}

	if err := inst.Validate(); err != nil {
		return entity.ChannelInstance{}, err
	}

	return s.store.UpsertChannelInstance(ctx, inst)
}

// ListInstances lists IM bot instances for a tenant project.
func (s *Service) ListInstances(ctx context.Context, accountID, projectID string) ([]entity.ChannelInstance, error) {
	return s.store.ListChannelInstances(ctx, strings.TrimSpace(accountID), strings.TrimSpace(projectID))
}

// UpsertBinding creates or updates a fine-grained group/DM binding and syncs OpenFGA.
func (s *Service) UpsertBinding(ctx context.Context, binding *entity.ChannelBinding) (entity.ChannelBinding, error) {
	if binding == nil {
		return entity.ChannelBinding{}, fmt.Errorf("%w: binding is required", entity.ErrInvalidChannel)
	}

	if err := binding.Validate(); err != nil {
		return entity.ChannelBinding{}, err
	}

	if _, err := s.store.GetChannelInstance(ctx, binding.AccountID, binding.InstanceID); err != nil {
		return entity.ChannelBinding{}, err
	}

	saved, err := s.store.UpsertChannelBinding(ctx, binding)
	if err != nil {
		return entity.ChannelBinding{}, err
	}

	if s.relations != nil {
		scope := agentoscore.TenantScope{AccountID: saved.AccountID, ProjectID: saved.ProjectID}
		if err := s.relations.WriteTuples(ctx, imBindingTuples(scope, saved.BindingID), nil); err != nil {
			return entity.ChannelBinding{}, fmt.Errorf("sync im_binding openfga tuples: %w", err)
		}
	}

	return saved, nil
}

// ListBindings lists IM bindings for a tenant project (optionally filtered by instance_id).
func (s *Service) ListBindings(ctx context.Context, accountID, projectID, instanceID string) ([]entity.ChannelBinding, error) {
	return s.store.ListChannelBindings(ctx, strings.TrimSpace(accountID), strings.TrimSpace(projectID), strings.TrimSpace(instanceID))
}

// DeleteBinding removes an IM binding and cleans up its OpenFGA project link.
func (s *Service) DeleteBinding(ctx context.Context, accountID, projectID, bindingID string) error {
	accountID = strings.TrimSpace(accountID)
	projectID = strings.TrimSpace(projectID)
	bindingID = strings.TrimSpace(bindingID)

	if err := s.store.DeleteChannelBinding(ctx, accountID, projectID, bindingID); err != nil {
		return err
	}

	if s.relations != nil {
		scope := agentoscore.TenantScope{AccountID: accountID, ProjectID: projectID}
		if err := s.relations.WriteTuples(ctx, nil, imBindingTuples(scope, bindingID)); err != nil {
			return fmt.Errorf("delete im_binding openfga tuples: %w", err)
		}
	}

	return nil
}
