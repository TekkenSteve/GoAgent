package request

import "encoding/json"

// AgentOSUpsertChannelInstance registers or updates a pure-channel IM bot instance.
type AgentOSUpsertChannelInstance struct {
	InstanceID      string          `json:"instance_id" validate:"required"`
	ProjectID       string          `json:"project_id" validate:"required"`
	Platform        string          `json:"platform" validate:"required"`
	BotName         string          `json:"bot_name" validate:"required"`
	GatewayKind     string          `json:"gateway_kind,omitempty"`
	GatewayEndpoint string          `json:"gateway_endpoint,omitempty"`
	ExternalBotID   string          `json:"external_bot_id,omitempty"`
	RateLimitRPM    int             `json:"rate_limit_rpm,omitempty"`
	Enabled         *bool           `json:"enabled,omitempty"`
	Metadata        json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
}

// AgentOSUpsertChannelBinding binds a specific IM group or DM (or "*") to an AgentOS backend.
type AgentOSUpsertChannelBinding struct {
	BindingID         string          `json:"binding_id" validate:"required"`
	ProjectID         string          `json:"project_id" validate:"required"`
	InstanceID        string          `json:"instance_id" validate:"required"`
	ChatScope         string          `json:"chat_scope" validate:"required"`
	ExternalChatID    string          `json:"external_chat_id,omitempty"`
	TriggerMode       string          `json:"trigger_mode,omitempty"`
	TriggerPrefix     string          `json:"trigger_prefix,omitempty"`
	AllowedUserIDs    []string        `json:"allowed_user_ids,omitempty"`
	TargetBackendKind string          `json:"target_backend_kind" validate:"required"`
	TargetBackendName string          `json:"target_backend_name" validate:"required"`
	AgentID           string          `json:"agent_id,omitempty"`
	ModelRef          string          `json:"model_ref,omitempty"`
	MCPProfileID      string          `json:"mcp_profile_id,omitempty"`
	SystemPrompt      string          `json:"system_prompt,omitempty"`
	Enabled           *bool           `json:"enabled,omitempty"`
	Metadata          json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
}

// AgentOSChannelInbound delivers a normalized inbound IM event from Koishi+Satori or octop-gateway.
type AgentOSChannelInbound struct {
	EventID           string `json:"event_id,omitempty"`
	InstanceID        string `json:"instance_id" validate:"required"`
	Platform          string `json:"platform,omitempty"`
	ChatScope         string `json:"chat_scope" validate:"required"`
	ExternalChatID    string `json:"external_chat_id" validate:"required"`
	ExternalThreadID  string `json:"external_thread_id,omitempty"`
	ExternalUserID    string `json:"external_user_id" validate:"required"`
	Text              string `json:"text" validate:"required"`
	MentionedBot      bool   `json:"mentioned_bot,omitempty"`
	ContinueActiveRun bool   `json:"continue_active_run,omitempty"`
}

// AgentOSChannelApprovalCallback submits an interactive IM approval card decision.
type AgentOSChannelApprovalCallback struct {
	EventID        string `json:"event_id,omitempty"`
	BindingID      string `json:"binding_id" validate:"required"`
	ActionID       string `json:"action_id" validate:"required"`
	ExternalUserID string `json:"external_user_id" validate:"required"`
	Approved       bool   `json:"approved"`
	Reason         string `json:"reason,omitempty"`
}
