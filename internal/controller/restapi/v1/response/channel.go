package response

import (
	"encoding/json"
	"time"

	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
)

// AgentOSChannelInstance is the public REST view of one IM bot instance.
type AgentOSChannelInstance struct {
	InstanceID      string          `json:"instance_id"`
	AccountID       string          `json:"account_id"`
	ProjectID       string          `json:"project_id"`
	Platform        string          `json:"platform"`
	BotName         string          `json:"bot_name"`
	GatewayKind     string          `json:"gateway_kind"`
	GatewayEndpoint string          `json:"gateway_endpoint,omitempty"`
	ExternalBotID   string          `json:"external_bot_id,omitempty"`
	RateLimitRPM    int             `json:"rate_limit_rpm"`
	Enabled         bool            `json:"enabled"`
	Metadata        json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

// AgentOSChannelBinding is the public REST view of one IM group/DM binding.
type AgentOSChannelBinding struct {
	BindingID         string          `json:"binding_id"`
	AccountID         string          `json:"account_id"`
	ProjectID         string          `json:"project_id"`
	InstanceID        string          `json:"instance_id"`
	ChatScope         string          `json:"chat_scope"`
	ExternalChatID    string          `json:"external_chat_id"`
	TriggerMode       string          `json:"trigger_mode"`
	TriggerPrefix     string          `json:"trigger_prefix,omitempty"`
	AllowedUserIDs    []string        `json:"allowed_user_ids"`
	TargetBackendKind string          `json:"target_backend_kind"`
	TargetBackendName string          `json:"target_backend_name"`
	AgentID           string          `json:"agent_id,omitempty"`
	ModelRef          string          `json:"model_ref,omitempty"`
	MCPProfileID      string          `json:"mcp_profile_id,omitempty"`
	SystemPrompt      string          `json:"system_prompt,omitempty"`
	Enabled           bool            `json:"enabled"`
	Metadata          json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// AgentOSChannelInboundResult reports the governance decision and dispatched run/thread.
type AgentOSChannelInboundResult struct {
	Decision     string `json:"decision"`
	Reason       string `json:"reason,omitempty"`
	BindingID    string `json:"binding_id,omitempty"`
	ThreadID     string `json:"thread_id,omitempty"`
	RunID        string `json:"run_id,omitempty"`
	Signaled     bool   `json:"signaled,omitempty"`
	AuditEventID string `json:"audit_event_id"`
}

// AgentOSChannelApprovalResult reports the GovernedAction status and audit event ID.
type AgentOSChannelApprovalResult struct {
	Decision     string                              `json:"decision"`
	AuditEventID string                              `json:"audit_event_id"`
	ActionStatus agentosprocess.GovernedActionStatus `json:"action_status"`
}

// AgentOSChannelAuditEvent is one append-only immutable IM audit record.
type AgentOSChannelAuditEvent struct {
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
	Metadata       json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	CreatedAt      time.Time       `json:"created_at"`
}

// AgentOSChannelAuditReport combines aggregated decision monitoring counts with recent audit rows.
type AgentOSChannelAuditReport struct {
	CountsByDecision map[string]int64           `json:"counts_by_decision"`
	Events           []AgentOSChannelAuditEvent `json:"events"`
}
