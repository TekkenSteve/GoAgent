// Package channel implements GoAgent's IM Center governance plane:
//   - Bot instance & fine-grained group/DM binding management (Koishi+Satori / octop-gateway),
//   - Fail-closed OpenFGA + allowlist authorization on every inbound message and approval card,
//   - Per-instance RPM rate limiting,
//   - Automatic thread linking, Run/Signal dispatch with MCP + Skill Hub enrichment, and
//   - Append-only immutable audit trails and decision monitoring summaries.
package channel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
)

const (
	_defaultAuditListLimit = 100
	_maxAuditListLimit     = 500
	_rateLimitWindow       = time.Minute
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

// Service implements IM Center governance, routing, rate limiting, and audit trails.
type Service struct {
	store      Store
	authorizer agentoscore.Authorizer
	relations  authz.RelationStore
	runs       RunDispatcher
	approvals  ApprovalResolver
	mcp        MCPMetadataResolver
	skills     SkillManifestResolver
	limiter    *slidingWindowLimiter
}

// NewService constructs the IM Center governance service.
func NewService(store Store, options ...Option) *Service {
	s := &Service{
		store:   store,
		limiter: newSlidingWindowLimiter(),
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

// InboundMessage is the normalized IM event delivered by Koishi+Satori or octop-gateway.
type InboundMessage struct {
	EventID           string
	InstanceID        string
	Platform          string
	ChatScope         string // "group" or "dm"
	ExternalChatID    string
	ExternalThreadID  string
	ExternalUserID    string
	Text              string
	MentionedBot      bool
	ContinueActiveRun bool
}

// InboundResult reports the governance decision, linked thread/run, and audit ID.
type InboundResult struct {
	Decision     string `json:"decision"`
	Reason       string `json:"reason,omitempty"`
	BindingID    string `json:"binding_id,omitempty"`
	ThreadID     string `json:"thread_id,omitempty"`
	RunID        string `json:"run_id,omitempty"`
	Signaled     bool   `json:"signaled,omitempty"`
	AuditEventID string `json:"audit_event_id"`
}

// HandleInbound enforces fail-closed binding resolution, trigger filtering,
// allowlist + OpenFGA authorization, RPM rate limiting, thread linking, run/signal
// dispatch, and append-only audit logging on every decision path.
func (s *Service) HandleInbound(ctx context.Context, caller agentoscore.Principal, msg *InboundMessage) (InboundResult, error) {
	if err := validateInboundMessage(msg); err != nil {
		return InboundResult{}, err
	}

	inst, err := s.store.GetChannelInstance(ctx, caller.AccountID, strings.TrimSpace(msg.InstanceID))
	if err != nil || !inst.Enabled {
		auditID := s.recordAudit(ctx, caller.AccountID, inst.ProjectID, msg, "", entity.ChannelDecisionDeniedInstance, "channel instance unknown or disabled", "")

		return InboundResult{Decision: entity.ChannelDecisionDeniedInstance, Reason: "channel instance unknown or disabled", AuditEventID: auditID}, entity.ErrChannelDisabled
	}

	binding, ok, err := s.matchBinding(ctx, caller.AccountID, &inst, msg)
	if err != nil {
		return InboundResult{}, err
	}

	if !ok {
		auditID := s.recordAudit(ctx, caller.AccountID, inst.ProjectID, msg, "", entity.ChannelDecisionDeniedUnbound, "no enabled binding matches chat", "")

		return InboundResult{Decision: entity.ChannelDecisionDeniedUnbound, Reason: "no enabled binding matches chat", AuditEventID: auditID}, agentoscore.ErrForbidden
	}

	return s.evaluateMatchedInbound(ctx, caller, &inst, &binding, msg)
}

func validateInboundMessage(msg *InboundMessage) error {
	if msg == nil || strings.TrimSpace(msg.InstanceID) == "" || strings.TrimSpace(msg.ExternalChatID) == "" || strings.TrimSpace(msg.ExternalUserID) == "" {
		return fmt.Errorf("%w: instance_id, external_chat_id, and external_user_id are required", entity.ErrInvalidChannel)
	}

	return nil
}

func (s *Service) evaluateMatchedInbound(
	ctx context.Context,
	caller agentoscore.Principal,
	inst *entity.ChannelInstance,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
) (InboundResult, error) {
	cleanedText, triggered := binding.MatchesTrigger(msg.Text, msg.MentionedBot)
	if !triggered {
		auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionIgnoredTrigger, "message did not match trigger policy", "")

		return InboundResult{Decision: entity.ChannelDecisionIgnoredTrigger, Reason: "message did not match trigger policy", BindingID: binding.BindingID, AuditEventID: auditID}, nil
	}

	if err := s.authorizeIMActor(ctx, caller, binding, msg.ExternalUserID, "channel:invoke"); err != nil {
		auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDeniedAuthz, err.Error(), "")

		return InboundResult{Decision: entity.ChannelDecisionDeniedAuthz, Reason: "forbidden", BindingID: binding.BindingID, AuditEventID: auditID}, err
	}

	if inst.RateLimitRPM > 0 && !s.limiter.Allow(inst.InstanceID, inst.RateLimitRPM, time.Now().UTC()) {
		auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDeniedRateLimit, "instance rate limit exceeded", "")

		return InboundResult{Decision: entity.ChannelDecisionDeniedRateLimit, Reason: "rate limit exceeded", BindingID: binding.BindingID, AuditEventID: auditID}, entity.ErrChannelRateLimited
	}

	return s.dispatchInbound(ctx, caller, inst, binding, msg, cleanedText)
}

func (s *Service) matchBinding(ctx context.Context, accountID string, inst *entity.ChannelInstance, msg *InboundMessage) (entity.ChannelBinding, bool, error) {
	candidates, err := s.store.MatchChannelBindings(ctx, accountID, inst.InstanceID, strings.TrimSpace(msg.ChatScope), strings.TrimSpace(msg.ExternalChatID))
	if err != nil {
		return entity.ChannelBinding{}, false, err
	}

	best, ok := entity.SelectBestChannelBinding(candidates)

	return best, ok, nil
}

func (s *Service) authorizeIMActor(
	ctx context.Context,
	caller agentoscore.Principal,
	binding *entity.ChannelBinding,
	externalUserID string,
	action agentoscore.Action,
) error {
	if !binding.AllowsUser(externalUserID) {
		return fmt.Errorf("%w: external user %q not in binding allowlist", agentoscore.ErrForbidden, externalUserID)
	}

	if s.authorizer == nil {
		return nil
	}

	imPrincipal, err := agentoscore.NewPrincipal(caller.AccountID, strings.TrimSpace(externalUserID), agentoscore.PrincipalSourceGateway)
	if err != nil {
		return err
	}

	scope, err := agentoscore.NewTenantScope(binding.AccountID, binding.ProjectID)
	if err != nil {
		return err
	}

	obj, err := agentoscore.NewObjectRef("im_binding", binding.BindingID, scope)
	if err != nil {
		return err
	}

	return s.authorizer.Authorize(ctx, &agentoscore.AuthorizeRequest{
		Principal: imPrincipal,
		Action:    action,
		Object:    obj,
	})
}

func (s *Service) dispatchInbound(
	ctx context.Context,
	caller agentoscore.Principal,
	inst *entity.ChannelInstance,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
	cleanedText string,
) (InboundResult, error) {
	if s.runs == nil {
		return InboundResult{}, fmt.Errorf("%w: agentos runtime is not configured for channel dispatch", errors.ErrUnsupported)
	}

	link, err := s.resolveOrCreateThreadLink(ctx, binding, msg)
	if err != nil {
		return InboundResult{}, err
	}

	imPrincipal, err := agentoscore.NewPrincipal(caller.AccountID, strings.TrimSpace(msg.ExternalUserID), agentoscore.PrincipalSourceGateway)
	if err != nil {
		return InboundResult{}, err
	}

	if msg.ContinueActiveRun && link.ActiveRunID != "" {
		ref, err := agentos.NewRunRef(imPrincipal, link.ActiveRunID)
		if err == nil {
			sig := agentoscore.Signal{
				Type:           agentoscore.SignalUserMessage,
				IdempotencyKey: resolveEventKey(msg.EventID, "sig"),
				ActorID:        imPrincipal.EffectiveActor(),
				Payload:        map[string]any{"content": cleanedText},
				SentAt:         time.Now().UTC(),
			}

			if err := s.runs.Signal(ctx, ref, &sig); err == nil {
				auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDispatched, "signaled active run", link.ActiveRunID)

				return InboundResult{
					Decision:     entity.ChannelDecisionDispatched,
					BindingID:    binding.BindingID,
					ThreadID:     link.ThreadID,
					RunID:        link.ActiveRunID,
					Signaled:     true,
					AuditEventID: auditID,
				}, nil
			}
		}
	}

	return s.startNewIMRun(ctx, imPrincipal, inst, binding, msg, &link, cleanedText)
}

func (s *Service) startNewIMRun(
	ctx context.Context,
	imPrincipal agentoscore.Principal,
	inst *entity.ChannelInstance,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
	link *entity.ChannelThreadLink,
	cleanedText string,
) (InboundResult, error) {
	scope := agentoscore.TenantScope{AccountID: binding.AccountID, ProjectID: binding.ProjectID}
	metadata := s.buildIMRunMetadata(ctx, imPrincipal, scope, inst, binding, msg)
	runID := fmt.Sprintf("im-%s-%d", binding.BindingID, time.Now().UTC().UnixNano())

	spec := agentos.RunSpec{
		RunID:          runID,
		ThreadID:       link.ThreadID,
		AccountID:      binding.AccountID,
		ProjectID:      binding.ProjectID,
		AgentID:        binding.AgentID,
		ModelRef:       binding.ModelRef,
		SystemPrompt:   binding.SystemPrompt,
		UserMessage:    cleanedText,
		IdempotencyKey: resolveEventKey(msg.EventID, runID),
		RequestedAt:    time.Now().UTC(),
		Metadata:       metadata,
		Backend: agentos.BackendRef{
			Kind: agentos.BackendKind(binding.TargetBackendKind),
			Name: binding.TargetBackendName,
		},
	}

	status, err := s.runs.Start(ctx, &spec)
	if err != nil {
		s.recordAudit(ctx, binding.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionError, err.Error(), runID)

		return InboundResult{}, err
	}

	link.ActiveRunID = status.RunID
	if _, linkErr := s.store.UpsertChannelThreadLink(ctx, link); linkErr != nil {
		return InboundResult{}, linkErr
	}

	auditID := s.recordAudit(ctx, binding.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDispatched, "started new run", status.RunID)

	return InboundResult{
		Decision:     entity.ChannelDecisionDispatched,
		BindingID:    binding.BindingID,
		ThreadID:     link.ThreadID,
		RunID:        status.RunID,
		AuditEventID: auditID,
	}, nil
}

func (s *Service) buildIMRunMetadata(
	ctx context.Context,
	principal agentoscore.Principal,
	scope agentoscore.TenantScope,
	inst *entity.ChannelInstance,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
) map[string]string {
	meta := map[string]string{
		entity.ChannelMetaInstanceID:     inst.InstanceID,
		entity.ChannelMetaBindingID:      binding.BindingID,
		entity.ChannelMetaPlatform:       string(inst.Platform),
		entity.ChannelMetaChatScope:      msg.ChatScope,
		entity.ChannelMetaExternalChatID: msg.ExternalChatID,
		entity.ChannelMetaExternalUserID: msg.ExternalUserID,
	}

	if s.mcp != nil && binding.MCPProfileID != "" {
		if profile, err := s.mcp.ResolveForRun(ctx, principal, scope, binding.MCPProfileID, binding.TargetBackendName); err == nil {
			if enriched, err := profile.InjectRunMetadata(meta); err == nil {
				meta = enriched
			}
		}
	}

	if s.skills != nil {
		if manifest, err := s.skills.ResolveManifest(ctx, principal, scope, binding.TargetBackendName); err == nil {
			if enriched, err := manifest.InjectRunMetadata(meta); err == nil {
				meta = enriched
			}
		}
	}

	return meta
}

func (s *Service) resolveOrCreateThreadLink(ctx context.Context, binding *entity.ChannelBinding, msg *InboundMessage) (entity.ChannelThreadLink, error) {
	extThread := strings.TrimSpace(msg.ExternalThreadID)

	existing, err := s.store.GetChannelThreadLink(ctx, binding.AccountID, binding.InstanceID, strings.TrimSpace(msg.ExternalChatID), extThread)
	if err == nil {
		return existing, nil
	}

	if !errors.Is(err, entity.ErrChannelNotFound) {
		return entity.ChannelThreadLink{}, err
	}

	sum := sha256.Sum256([]byte(binding.AccountID + "\x00" + binding.InstanceID + "\x00" + msg.ExternalChatID + "\x00" + extThread))
	idHex := hex.EncodeToString(sum[:12])

	link := entity.ChannelThreadLink{
		LinkID:           "chl-" + idHex,
		AccountID:        binding.AccountID,
		ProjectID:        binding.ProjectID,
		InstanceID:       binding.InstanceID,
		ExternalChatID:   strings.TrimSpace(msg.ExternalChatID),
		ExternalThreadID: extThread,
		ThreadID:         "thread-im-" + idHex,
	}

	return s.store.UpsertChannelThreadLink(ctx, &link)
}

// ApprovalCallbackRequest carries a button-click decision from an IM approval card.
type ApprovalCallbackRequest struct {
	EventID        string
	BindingID      string
	ActionID       string
	ExternalUserID string
	Approved       bool
	Reason         string
}

// ApprovalCallbackResult reports the GovernedAction status and immutable audit event ID.
type ApprovalCallbackResult struct {
	Decision     string                              `json:"decision"`
	AuditEventID string                              `json:"audit_event_id"`
	ActionStatus agentosprocess.GovernedActionStatus `json:"action_status"`
}

// HandleApprovalCallback authorizes the IM user against OpenFGA channel:approve,
// resolves the GoAgent GovernedAction, and writes an immutable audit event.
func (s *Service) HandleApprovalCallback(ctx context.Context, caller agentoscore.Principal, req *ApprovalCallbackRequest) (ApprovalCallbackResult, error) {
	if req == nil || strings.TrimSpace(req.BindingID) == "" || strings.TrimSpace(req.ActionID) == "" || strings.TrimSpace(req.ExternalUserID) == "" {
		return ApprovalCallbackResult{}, fmt.Errorf("%w: binding_id, action_id, and external_user_id are required", entity.ErrInvalidChannel)
	}

	binding, err := s.store.GetChannelBinding(ctx, caller.AccountID, strings.TrimSpace(req.BindingID))
	if err != nil {
		return ApprovalCallbackResult{}, err
	}

	syntheticMsg := &InboundMessage{
		EventID:        req.EventID,
		InstanceID:     binding.InstanceID,
		ChatScope:      binding.ChatScope,
		ExternalChatID: binding.ExternalChatID,
		ExternalUserID: req.ExternalUserID,
	}

	if err := s.authorizeIMActor(ctx, caller, &binding, req.ExternalUserID, "channel:approve"); err != nil {
		auditID := s.recordApprovalAudit(ctx, &binding, syntheticMsg, entity.ChannelDecisionDeniedAuthz, err.Error(), req.ActionID)

		return ApprovalCallbackResult{Decision: entity.ChannelDecisionDeniedAuthz, AuditEventID: auditID}, err
	}

	if s.approvals == nil {
		return ApprovalCallbackResult{}, fmt.Errorf("%w: governance runtime is not configured for approval callbacks", errors.ErrUnsupported)
	}

	ref := agentosprocess.ActionRef{
		ActionID:  strings.TrimSpace(req.ActionID),
		AccountID: binding.AccountID,
		ProjectID: binding.ProjectID,
	}

	decision := agentosprocess.ActionApprovalDecision{
		IdempotencyKey: resolveEventKey(req.EventID, "im-approval-"+ref.ActionID),
		Approved:       req.Approved,
		Actor:          agentosprocess.ActorRef{Kind: "im_user", ActorID: strings.TrimSpace(req.ExternalUserID)},
		Reason:         strings.TrimSpace(req.Reason),
		DecidedAt:      time.Now().UTC(),
	}

	status, err := s.approvals.ResolveActionApproval(ctx, ref, &decision)
	if err != nil {
		return ApprovalCallbackResult{}, err
	}

	auditDecision := entity.ChannelDecisionApprovalRejected
	if req.Approved {
		auditDecision = entity.ChannelDecisionApprovalApproved
	}

	auditID := s.recordApprovalAudit(ctx, &binding, syntheticMsg, auditDecision, decision.Reason, ref.ActionID)

	return ApprovalCallbackResult{
		Decision:     auditDecision,
		AuditEventID: auditID,
		ActionStatus: status,
	}, nil
}

// AuditReport bundles recent immutable channel audit events with aggregated decision counters.
type AuditReport struct {
	CountsByDecision map[string]int64           `json:"counts_by_decision"`
	Events           []entity.ChannelAuditEvent `json:"events"`
}

// ListAudits returns immutable IM audit events and aggregated monitoring counters.
func (s *Service) ListAudits(ctx context.Context, accountID, projectID, decision, bindingID string, limit int) (AuditReport, error) {
	if limit <= 0 {
		limit = _defaultAuditListLimit
	}

	if limit > _maxAuditListLimit {
		limit = _maxAuditListLimit
	}

	events, err := s.store.ListChannelAuditEvents(ctx, strings.TrimSpace(accountID), strings.TrimSpace(projectID), strings.TrimSpace(decision), strings.TrimSpace(bindingID), limit)
	if err != nil {
		return AuditReport{}, err
	}

	counts, err := s.store.CountChannelAuditEventsByDecision(ctx, strings.TrimSpace(accountID), strings.TrimSpace(projectID))
	if err != nil {
		return AuditReport{}, err
	}

	return AuditReport{
		CountsByDecision: counts,
		Events:           events,
	}, nil
}

func (s *Service) recordAudit(
	ctx context.Context,
	accountID, projectID string,
	msg *InboundMessage,
	bindingID, decision, reason, runID string,
) string {
	evt := entity.ChannelAuditEvent{
		EventID:        fmt.Sprintf("cha-%d", time.Now().UTC().UnixNano()),
		AccountID:      accountID,
		ProjectID:      projectID,
		InstanceID:     strings.TrimSpace(msg.InstanceID),
		BindingID:      bindingID,
		Platform:       strings.TrimSpace(msg.Platform),
		ChatScope:      strings.TrimSpace(msg.ChatScope),
		ExternalChatID: strings.TrimSpace(msg.ExternalChatID),
		ExternalUserID: strings.TrimSpace(msg.ExternalUserID),
		EventKind:      entity.ChannelAuditKindInbound,
		Decision:       decision,
		Reason:         reason,
		RunID:          runID,
		Metadata:       json.RawMessage(`{}`),
	}

	if saved, err := s.store.InsertChannelAuditEvent(ctx, &evt); err == nil {
		return saved.EventID
	}

	return evt.EventID
}

func (s *Service) recordApprovalAudit(
	ctx context.Context,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
	decision, reason, actionID string,
) string {
	evt := entity.ChannelAuditEvent{
		EventID:        fmt.Sprintf("cha-%d", time.Now().UTC().UnixNano()),
		AccountID:      binding.AccountID,
		ProjectID:      binding.ProjectID,
		InstanceID:     binding.InstanceID,
		BindingID:      binding.BindingID,
		ChatScope:      binding.ChatScope,
		ExternalChatID: binding.ExternalChatID,
		ExternalUserID: strings.TrimSpace(msg.ExternalUserID),
		EventKind:      entity.ChannelAuditKindApproval,
		Decision:       decision,
		Reason:         reason,
		ActionID:       actionID,
		Metadata:       json.RawMessage(`{}`),
	}

	if saved, err := s.store.InsertChannelAuditEvent(ctx, &evt); err == nil {
		return saved.EventID
	}

	return evt.EventID
}

func imBindingTuples(scope agentoscore.TenantScope, bindingID string) []authz.Tuple {
	return []authz.Tuple{
		{User: authz.ProjectObjectID(scope), Relation: "project", Object: "im_binding:" + strings.TrimSpace(bindingID)},
	}
}

func resolveEventKey(eventID, fallback string) string {
	if trimmed := strings.TrimSpace(eventID); trimmed != "" {
		return trimmed
	}

	return fallback
}

type slidingWindowLimiter struct {
	mu      sync.Mutex
	buckets map[string][]time.Time
}

func newSlidingWindowLimiter() *slidingWindowLimiter {
	return &slidingWindowLimiter{buckets: make(map[string][]time.Time)}
}

func (l *slidingWindowLimiter) Allow(key string, limitRPM int, now time.Time) bool {
	if limitRPM <= 0 {
		return true
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	cutoff := now.Add(-_rateLimitWindow)
	stamps := l.buckets[key]
	kept := stamps[:0]

	for _, ts := range stamps {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}

	if len(kept) >= limitRPM {
		l.buckets[key] = kept

		return false
	}

	l.buckets[key] = append(kept, now)

	return true
}
