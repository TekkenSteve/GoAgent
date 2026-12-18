package response

import (
	"encoding/json"
	"time"

	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
)

// AgentOSMCPProfile is the public REST view of one MCP Hub profile binding.
type AgentOSMCPProfile struct {
	ProfileID             string          `json:"profile_id"`
	AccountID             string          `json:"account_id"`
	ProjectID             string          `json:"project_id"`
	Name                  string          `json:"name"`
	Description           string          `json:"description,omitempty"`
	GatewayKind           string          `json:"gateway_kind"`
	GatewayEndpoint       string          `json:"gateway_endpoint"`
	VirtualKeyRef         string          `json:"virtual_key_ref,omitempty"`
	AllowedTools          []string        `json:"allowed_tools"`
	ApprovalRequiredTools []string        `json:"approval_required_tools"`
	Metadata              json.RawMessage `json:"metadata,omitempty" swaggertype:"object"`
	Enabled               bool            `json:"enabled"`
	CreatedAt             time.Time       `json:"created_at"`
	UpdatedAt             time.Time       `json:"updated_at"`
}

// AgentOSMCPToolEvaluation is the public REST view of one MCP tool policy check.
type AgentOSMCPToolEvaluation struct {
	ProfileID        string                               `json:"profile_id"`
	ToolName         string                               `json:"tool_name"`
	Allowed          bool                                 `json:"allowed"`
	RequiresApproval bool                                 `json:"requires_approval"`
	Reason           string                               `json:"reason,omitempty"`
	GovernedAction   *agentosprocess.GovernedActionStatus `json:"governed_action,omitempty"`
}
