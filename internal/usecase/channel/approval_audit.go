package channel

import (
	"context"
	"encoding/json"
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
	_defaultAuditListLimit = 100
	_maxAuditListLimit     = 500
)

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
