package entity

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// ChannelPlatform names the IM platform bridged by the pure-channel gateway.
type ChannelPlatform string

const (
	ChannelPlatformFeishu   ChannelPlatform = "feishu"
	ChannelPlatformDingTalk ChannelPlatform = "dingtalk"
	ChannelPlatformWeCom    ChannelPlatform = "wecom"
	ChannelPlatformQQ       ChannelPlatform = "qq"
	ChannelPlatformSlack    ChannelPlatform = "slack"
	ChannelPlatformDiscord  ChannelPlatform = "discord"
	ChannelPlatformTelegram ChannelPlatform = "telegram"
	ChannelPlatformWhatsApp ChannelPlatform = "whatsapp"
	ChannelPlatformLine     ChannelPlatform = "line"
	ChannelPlatformCustom   ChannelPlatform = "custom"

	ChannelGatewayKoishiSatori = "koishi_satori"
	ChannelGatewayOctop        = "octop_gateway"
	ChannelGatewayCustom       = "custom"

	ChannelChatScopeGroup = "group"
	ChannelChatScopeDM    = "dm"
	ChannelChatScopeAny   = "any"

	ChannelTriggerMention = "mention"
	ChannelTriggerPrefix  = "prefix"
	ChannelTriggerAll     = "all"

	ChannelAuditKindInbound  = "inbound_message"
	ChannelAuditKindApproval = "approval_callback"

	ChannelDecisionDispatched       = "dispatched"
	ChannelDecisionIgnoredTrigger   = "ignored_trigger"
	ChannelDecisionDeniedInstance   = "denied_instance"
	ChannelDecisionDeniedUnbound    = "denied_unbound"
	ChannelDecisionDeniedAuthz      = "denied_authz"
	ChannelDecisionDeniedRateLimit  = "denied_rate_limit"
	ChannelDecisionApprovalApproved = "approval_approved"
	ChannelDecisionApprovalRejected = "approval_rejected"
	ChannelDecisionError            = "error"

	// Standardized agentos.channel.* metadata keys injected into dispatched runs.
	ChannelMetaInstanceID     = "agentos.channel.instance_id"
	ChannelMetaBindingID      = "agentos.channel.binding_id"
	ChannelMetaPlatform       = "agentos.channel.platform"
	ChannelMetaChatScope      = "agentos.channel.chat_scope"
	ChannelMetaExternalChatID = "agentos.channel.external_chat_id"
	ChannelMetaExternalUserID = "agentos.channel.external_user_id"

	_defaultChannelRateLimitRPM = 60
)

var (
	// ErrInvalidChannel reports a malformed channel instance, binding, or inbound payload.
	ErrInvalidChannel = errors.New("invalid channel specification")
	// ErrChannelNotFound reports a missing channel instance or binding.
	ErrChannelNotFound = errors.New("channel resource not found")
	// ErrChannelConflict reports a duplicate instance/binding conflict.
	ErrChannelConflict = errors.New("channel resource conflict")
	// ErrChannelDisabled reports an inactive IM instance or binding.
	ErrChannelDisabled = errors.New("channel instance or binding is disabled")
	// ErrChannelRateLimited reports an inbound message rejected by the instance RPM limit.
	ErrChannelRateLimited = errors.New("channel rate limit exceeded")
)

// ChannelInstance represents one configured IM bot on Koishi+Satori or octop-gateway.
type ChannelInstance struct {
	InstanceID      string          `json:"instance_id"`
	AccountID       string          `json:"account_id"`
	ProjectID       string          `json:"project_id"`
	Platform        ChannelPlatform `json:"platform"`
	BotName         string          `json:"bot_name"`
	GatewayKind     string          `json:"gateway_kind"`
	GatewayEndpoint string          `json:"gateway_endpoint,omitempty"`
	ExternalBotID   string          `json:"external_bot_id,omitempty"`
	RateLimitRPM    int             `json:"rate_limit_rpm"`
	Enabled         bool            `json:"enabled"`
	Metadata        json.RawMessage `json:"metadata,omitempty"`
	CreatedAt       time.Time       `json:"created_at,omitzero"`
	UpdatedAt       time.Time       `json:"updated_at,omitzero"`
}

// Validate normalizes and validates a ChannelInstance.
func (c *ChannelInstance) Validate() error {
	c.normalizeFields()

	if c.InstanceID == "" || c.AccountID == "" || c.ProjectID == "" || c.BotName == "" {
		return fmt.Errorf("%w: instance_id, account_id, project_id, and bot_name are required", ErrInvalidChannel)
	}

	if !isValidChannelPlatform(c.Platform) || !isValidChannelGatewayKind(c.GatewayKind) || c.RateLimitRPM < 0 {
		return fmt.Errorf("%w: invalid platform, gateway_kind, or rate_limit_rpm", ErrInvalidChannel)
	}

	return validateJSONObject(c.Metadata)
}

func (c *ChannelInstance) normalizeFields() {
	c.InstanceID = strings.TrimSpace(c.InstanceID)
	c.AccountID = strings.TrimSpace(c.AccountID)
	c.ProjectID = strings.TrimSpace(c.ProjectID)
	c.BotName = strings.TrimSpace(c.BotName)
	c.GatewayKind = strings.TrimSpace(c.GatewayKind)
	c.GatewayEndpoint = strings.TrimSpace(c.GatewayEndpoint)
	c.ExternalBotID = strings.TrimSpace(c.ExternalBotID)

	if c.GatewayKind == "" {
		c.GatewayKind = ChannelGatewayKoishiSatori
	}

	if c.RateLimitRPM == 0 {
		c.RateLimitRPM = _defaultChannelRateLimitRPM
	}

	if strings.TrimSpace(string(c.Metadata)) == "" {
		c.Metadata = json.RawMessage(`{}`)
	}
}

// ChannelTriggerPolicy configures when an inbound IM message activates a
// binding and which external users are permitted to invoke it.
type ChannelTriggerPolicy struct {
	TriggerMode    string   `json:"trigger_mode"`
	TriggerPrefix  string   `json:"trigger_prefix,omitempty"`
	AllowedUserIDs []string `json:"allowed_user_ids"`
}

// ChannelRouteTarget identifies the AgentOS backend, model, MCP profile, and
// system prompt a matched IM binding dispatches to.
type ChannelRouteTarget struct {
	TargetBackendKind string `json:"target_backend_kind"`
	TargetBackendName string `json:"target_backend_name"`
	AgentID           string `json:"agent_id,omitempty"`
	ModelRef          string `json:"model_ref,omitempty"`
	MCPProfileID      string `json:"mcp_profile_id,omitempty"`
	SystemPrompt      string `json:"system_prompt,omitempty"`
}

// ChannelBinding maps a specific IM group or DM (or "*" wildcard) to an AgentOS
// backend, optional MCP profile, and per-binding trigger/user allowlist policy.
type ChannelBinding struct {
	BindingID      string `json:"binding_id"`
	AccountID      string `json:"account_id"`
	ProjectID      string `json:"project_id"`
	InstanceID     string `json:"instance_id"`
	ChatScope      string `json:"chat_scope"`
	ExternalChatID string `json:"external_chat_id"`
	ChannelTriggerPolicy
	ChannelRouteTarget
	Enabled   bool            `json:"enabled"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
	CreatedAt time.Time       `json:"created_at,omitzero"`
	UpdatedAt time.Time       `json:"updated_at,omitzero"`
}

// Validate normalizes and validates a ChannelBinding.
func (b *ChannelBinding) Validate() error {
	b.normalizeFields()

	if !b.hasRequiredFields() {
		return fmt.Errorf("%w: binding_id, account_id, project_id, instance_id, and target_backend_name are required", ErrInvalidChannel)
	}

	if !isValidChatScope(b.ChatScope) || !isValidTriggerMode(b.TriggerMode) || !isValidTargetBackendKind(b.TargetBackendKind) {
		return fmt.Errorf("%w: invalid chat_scope, trigger_mode, or target_backend_kind", ErrInvalidChannel)
	}

	if b.TriggerMode == ChannelTriggerPrefix && b.TriggerPrefix == "" {
		return fmt.Errorf("%w: trigger_prefix is required when trigger_mode is prefix", ErrInvalidChannel)
	}

	return validateJSONObject(b.Metadata)
}

func (b *ChannelBinding) hasRequiredFields() bool {
	return b.BindingID != "" && b.AccountID != "" && b.ProjectID != "" && b.InstanceID != "" && b.TargetBackendName != ""
}

func validateJSONObject(raw json.RawMessage) error {
	var meta map[string]any
	if err := json.Unmarshal(raw, &meta); err != nil {
		return fmt.Errorf("%w: metadata must be a JSON object: %w", ErrInvalidChannel, err)
	}

	return nil
}

func (b *ChannelBinding) normalizeFields() {
	b.BindingID = strings.TrimSpace(b.BindingID)
	b.AccountID = strings.TrimSpace(b.AccountID)
	b.ProjectID = strings.TrimSpace(b.ProjectID)
	b.InstanceID = strings.TrimSpace(b.InstanceID)
	b.ChatScope = strings.TrimSpace(b.ChatScope)
	b.ExternalChatID = strings.TrimSpace(b.ExternalChatID)
	b.TriggerMode = strings.TrimSpace(b.TriggerMode)
	b.TriggerPrefix = strings.TrimSpace(b.TriggerPrefix)
	b.TargetBackendKind = strings.TrimSpace(b.TargetBackendKind)
	b.TargetBackendName = strings.TrimSpace(b.TargetBackendName)
	b.AgentID = strings.TrimSpace(b.AgentID)
	b.ModelRef = strings.TrimSpace(b.ModelRef)
	b.MCPProfileID = strings.TrimSpace(b.MCPProfileID)

	if b.ExternalChatID == "" {
		b.ExternalChatID = "*"
	}

	if b.TriggerMode == "" {
		b.TriggerMode = ChannelTriggerMention
	}

	b.AllowedUserIDs = normalizeToolPatterns(b.AllowedUserIDs)

	if strings.TrimSpace(string(b.Metadata)) == "" {
		b.Metadata = json.RawMessage(`{}`)
	}
}

// MatchesTrigger reports whether an inbound message triggers this binding and
// returns the cleaned user message (stripping trigger_prefix when applicable).
func (b *ChannelBinding) MatchesTrigger(text string, mentionedBot bool) (cleaned string, matched bool) {
	trimmed := strings.TrimSpace(text)

	switch b.TriggerMode {
	case ChannelTriggerAll:
		return trimmed, true
	case ChannelTriggerMention:
		return trimmed, mentionedBot
	case ChannelTriggerPrefix:
		if !strings.HasPrefix(trimmed, b.TriggerPrefix) {
			return "", false
		}

		return strings.TrimSpace(strings.TrimPrefix(trimmed, b.TriggerPrefix)), true
	default:
		return "", false
	}
}

// AllowsUser checks the optional per-binding allowed_user_ids list.
// When empty, user authorization defers to OpenFGA / Authorizer.
func (b *ChannelBinding) AllowsUser(externalUserID string) bool {
	if len(b.AllowedUserIDs) == 0 {
		return true
	}

	uid := strings.TrimSpace(externalUserID)

	return slices.Contains(b.AllowedUserIDs, "*") || slices.Contains(b.AllowedUserIDs, uid)
}

// SelectBestChannelBinding chooses the most specific binding among matches:
// exact external_chat_id beats "*", and exact chat_scope ("group"/"dm") beats "any".
func SelectBestChannelBinding(candidates []ChannelBinding) (ChannelBinding, bool) {
	if len(candidates) == 0 {
		return ChannelBinding{}, false
	}

	best := candidates[0]
	bestScore := bindingSpecificity(&best)

	for i := 1; i < len(candidates); i++ {
		score := bindingSpecificity(&candidates[i])
		if score > bestScore {
			best = candidates[i]
			bestScore = score
		}
	}

	return best, true
}

func bindingSpecificity(b *ChannelBinding) int {
	score := 0
	if b.ExternalChatID != "*" {
		score += 2
	}

	if b.ChatScope != ChannelChatScopeAny {
		score++
	}

	return score
}

// ChannelThreadLink idempotently maps an IM chat/thread to an AgentOS thread and active run.
type ChannelThreadLink struct {
	LinkID           string    `json:"link_id"`
	AccountID        string    `json:"account_id"`
	ProjectID        string    `json:"project_id"`
	InstanceID       string    `json:"instance_id"`
	ExternalChatID   string    `json:"external_chat_id"`
	ExternalThreadID string    `json:"external_thread_id,omitempty"`
	ThreadID         string    `json:"thread_id"`
	ActiveRunID      string    `json:"active_run_id,omitempty"`
	UpdatedAt        time.Time `json:"updated_at,omitzero"`
}

// ChannelAuditEvent is one append-only immutable audit record for IM governance.
type ChannelAuditEvent struct {
	EventID        string          `json:"event_id"`
	AccountID      string          `json:"account_id"`
	ProjectID      string          `json:"project_id"`
	InstanceID     string          `json:"instance_id,omitempty"`
	BindingID      string          `json:"binding_id,omitempty"`
	Platform       string          `json:"platform,omitempty"`
	ChatScope      string          `json:"chat_scope,omitempty"`
	ExternalChatID string          `json:"external_chat_id,omitempty"`
	ExternalUserID string          `json:"external_user_id,omitempty"`
	EventKind      string          `json:"event_kind"`
	Decision       string          `json:"decision"`
	Reason         string          `json:"reason,omitempty"`
	RunID          string          `json:"run_id,omitempty"`
	ActionID       string          `json:"action_id,omitempty"`
	Metadata       json.RawMessage `json:"metadata,omitempty"`
	CreatedAt      time.Time       `json:"created_at,omitzero"`
}

func isValidChannelPlatform(p ChannelPlatform) bool {
	switch p {
	case ChannelPlatformFeishu, ChannelPlatformDingTalk, ChannelPlatformWeCom,
		ChannelPlatformQQ, ChannelPlatformSlack, ChannelPlatformDiscord,
		ChannelPlatformTelegram, ChannelPlatformWhatsApp, ChannelPlatformLine,
		ChannelPlatformCustom:
		return true
	default:
		return false
	}
}

func isValidChannelGatewayKind(kind string) bool {
	switch kind {
	case ChannelGatewayKoishiSatori, ChannelGatewayOctop, ChannelGatewayCustom:
		return true
	default:
		return false
	}
}

func isValidChatScope(scope string) bool {
	return scope == ChannelChatScopeGroup || scope == ChannelChatScopeDM || scope == ChannelChatScopeAny
}

func isValidTriggerMode(mode string) bool {
	return mode == ChannelTriggerMention || mode == ChannelTriggerPrefix || mode == ChannelTriggerAll
}

func isValidTargetBackendKind(kind string) bool {
	switch kind {
	case "http", "grpc", "dsh", "temporal_external":
		return true
	default:
		return false
	}
}
