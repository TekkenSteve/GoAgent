package request

import "encoding/json"

// AgentOSUpsertMCPProfile creates or updates a tenant-scoped MCP Hub profile.
type AgentOSUpsertMCPProfile struct {
	ProfileID             string          `json:"profile_id" validate:"required"`
	ProjectID             string          `json:"project_id" validate:"required"`
	Name                  string          `json:"name" validate:"required"`
	Description           string          `json:"description,omitempty"`
	GatewayKind           string          `json:"gateway_kind,omitempty"`
	GatewayEndpoint       string          `json:"gateway_endpoint" validate:"required"`
	VirtualKeyRef         string          `json:"virtual_key_ref,omitempty"`
	AllowedTools          []string        `json:"allowed_tools,omitempty"`
	ApprovalRequiredTools []string        `json:"approval_required_tools,omitempty"`
	Metadata              json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	Enabled               *bool           `json:"enabled,omitempty"`
}

// AgentOSEvaluateMCPTool checks a tool call against an MCP profile policy and
// optionally opens a GovernedAction approval request when flagged high-risk.
type AgentOSEvaluateMCPTool struct {
	ProjectID              string `json:"project_id" validate:"required"`
	ToolName               string `json:"tool_name" validate:"required"`
	RunID                  string `json:"run_id,omitempty"`
	ProcessID              string `json:"process_id,omitempty"`
	ActionID               string `json:"action_id,omitempty"`
	IdempotencyKey         string `json:"idempotency_key,omitempty"`
	Intent                 string `json:"intent,omitempty"`
	ApprovalTimeoutSeconds int64  `json:"approval_timeout_seconds,omitempty"`
	RequestApproval        bool   `json:"request_approval,omitempty"`
}
