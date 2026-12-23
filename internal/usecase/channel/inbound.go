package channel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/entity"
)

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

	if inst.RateLimitRPM > 0 {
		allowed, err := s.limiter.Allow(ctx, inst.AccountID+":"+inst.InstanceID, inst.RateLimitRPM)
		if err != nil {
			auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionError, err.Error(), "")

			return InboundResult{Decision: entity.ChannelDecisionError, Reason: "rate limiter unavailable", BindingID: binding.BindingID, AuditEventID: auditID}, err
		}

		if !allowed {
			auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDeniedRateLimit, "instance rate limit exceeded", "")

			return InboundResult{Decision: entity.ChannelDecisionDeniedRateLimit, Reason: "rate limit exceeded", BindingID: binding.BindingID, AuditEventID: auditID}, entity.ErrChannelRateLimited
		}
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
		if result, signaled := s.trySignalActiveRun(ctx, caller, imPrincipal, binding, msg, &link, cleanedText); signaled {
			return result, nil
		}
	}

	return s.startNewIMRun(ctx, imPrincipal, inst, binding, msg, &link, cleanedText)
}

func (s *Service) trySignalActiveRun(
	ctx context.Context,
	caller, imPrincipal agentoscore.Principal,
	binding *entity.ChannelBinding,
	msg *InboundMessage,
	link *entity.ChannelThreadLink,
	cleanedText string,
) (InboundResult, bool) {
	ref, err := agentos.NewRunRef(imPrincipal, link.ActiveRunID)
	if err != nil {
		return InboundResult{}, false
	}

	sig := agentoscore.Signal{
		Type:           agentoscore.SignalUserMessage,
		IdempotencyKey: resolveEventKey(msg.EventID, "sig"),
		ActorID:        imPrincipal.EffectiveActor(),
		Payload:        map[string]any{"content": cleanedText},
		SentAt:         time.Now().UTC(),
	}

	if err := s.runs.Signal(ctx, ref, &sig); err != nil {
		return InboundResult{}, false
	}

	auditID := s.recordAudit(ctx, caller.AccountID, binding.ProjectID, msg, binding.BindingID, entity.ChannelDecisionDispatched, "signaled active run", link.ActiveRunID)

	return InboundResult{
		Decision:     entity.ChannelDecisionDispatched,
		BindingID:    binding.BindingID,
		ThreadID:     link.ThreadID,
		RunID:        link.ActiveRunID,
		Signaled:     true,
		AuditEventID: auditID,
	}, true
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
