package entity

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"path"
	"strings"
	"time"
)

// MCPGatewayKind identifies the external MCP gateway hub fronting upstream MCP servers.
type MCPGatewayKind string

const (
	// MCPGatewayBifrost targets Bifrost's built-in MCP Gateway (default Phase 1 hub).
	MCPGatewayBifrost MCPGatewayKind = "bifrost"
	// MCPGatewayContextForge targets IBM ContextForge MCP Gateway.
	MCPGatewayContextForge MCPGatewayKind = "contextforge"
	// MCPGatewayCustom targets any Streamable-HTTP/SSE compliant external MCP hub.
	MCPGatewayCustom MCPGatewayKind = "custom"

	// Run metadata keys injected when a run is dispatched with an mcp_profile_id.
	MCPMetaProfileID       = "agentos.mcp.profile_id"
	MCPMetaGatewayKind     = "agentos.mcp.gateway_kind"
	MCPMetaGatewayEndpoint = "agentos.mcp.gateway_endpoint"
	MCPMetaVirtualKeyRef   = "agentos.mcp.virtual_key_ref"
	MCPMetaPolicyJSON      = "agentos.mcp.policy_json"
)

var (
	// ErrInvalidMCPProfile reports a malformed or incomplete MCP profile specification.
	ErrInvalidMCPProfile = errors.New("invalid mcp profile")
	// ErrMCPProfileNotFound reports a missing or out-of-scope MCP profile.
	ErrMCPProfileNotFound = errors.New("mcp profile not found")
	// ErrMCPProfileConflict reports an MCP profile ID or name conflict across tenants/projects.
	ErrMCPProfileConflict = errors.New("mcp profile conflict")
	// ErrMCPProfileDisabled reports an attempt to dispatch or evaluate a disabled MCP profile.
	ErrMCPProfileDisabled = errors.New("mcp profile is disabled")
	// ErrMCPToolNotAllowed reports a tool invocation blocked by the profile's allowlist.
	ErrMCPToolNotAllowed = errors.New("mcp tool is not allowed by profile")
)

// MCPProfileListFilter scopes MCP profile listing queries.
type MCPProfileListFilter struct {
	AccountID   string
	ProjectID   string
	OnlyEnabled bool
}

// MCPProfile binds a tenant project to an external MCP Gateway (Bifrost,
// ContextForge, or custom) together with a tool allowlist and a list of
// high-risk tools that require GoAgent GovernedAction approval before execution.
type MCPProfile struct {
	ProfileID             string          `json:"profile_id"`
	AccountID             string          `json:"account_id"`
	ProjectID             string          `json:"project_id"`
	Name                  string          `json:"name"`
	Description           string          `json:"description,omitempty"`
	GatewayKind           MCPGatewayKind  `json:"gateway_kind"`
	GatewayEndpoint       string          `json:"gateway_endpoint"`
	VirtualKeyRef         string          `json:"virtual_key_ref,omitempty"`
	AllowedTools          []string        `json:"allowed_tools"`
	ApprovalRequiredTools []string        `json:"approval_required_tools"`
	Metadata              json.RawMessage `json:"metadata,omitempty"`
	Enabled               bool            `json:"enabled"`
	CreatedAt             time.Time       `json:"created_at,omitzero"`
	UpdatedAt             time.Time       `json:"updated_at,omitzero"`
}

// MCPPolicySummary is the compact JSON policy embedded into RunSpec.Metadata
// so external agent backends know which tools are permitted and which require
// a GoAgent GovernedAction approval before execution.
type MCPPolicySummary struct {
	AllowedTools          []string `json:"allowed_tools"`
	ApprovalRequiredTools []string `json:"approval_required_tools"`
}

// Normalize trims string fields, fills default gateway kind / empty JSON shapes,
// and deduplicates tool pattern slices.
func (p *MCPProfile) Normalize() {
	p.ProfileID = strings.TrimSpace(p.ProfileID)
	p.AccountID = strings.TrimSpace(p.AccountID)
	p.ProjectID = strings.TrimSpace(p.ProjectID)
	p.Name = strings.TrimSpace(p.Name)
	p.Description = strings.TrimSpace(p.Description)
	p.GatewayEndpoint = strings.TrimSpace(p.GatewayEndpoint)
	p.VirtualKeyRef = strings.TrimSpace(p.VirtualKeyRef)

	if p.GatewayKind == "" {
		p.GatewayKind = MCPGatewayBifrost
	}

	p.AllowedTools = normalizeToolPatterns(p.AllowedTools)
	p.ApprovalRequiredTools = normalizeToolPatterns(p.ApprovalRequiredTools)

	if strings.TrimSpace(string(p.Metadata)) == "" {
		p.Metadata = json.RawMessage(`{}`)
	}
}

// Validate checks required identity, gateway URL, gateway kind, and JSON metadata.
func (p *MCPProfile) Validate() error {
	p.Normalize()

	if p.ProfileID == "" || p.AccountID == "" || p.ProjectID == "" || p.Name == "" {
		return fmt.Errorf("%w: profile_id, account_id, project_id, and name are required", ErrInvalidMCPProfile)
	}

	if err := p.validateGateway(); err != nil {
		return err
	}

	var meta map[string]any
	if err := json.Unmarshal(p.Metadata, &meta); err != nil {
		return fmt.Errorf("%w: metadata must be a JSON object: %w", ErrInvalidMCPProfile, err)
	}

	return nil
}

func (p *MCPProfile) validateGateway() error {
	switch p.GatewayKind {
	case MCPGatewayBifrost, MCPGatewayContextForge, MCPGatewayCustom:
	default:
		return fmt.Errorf("%w: unsupported gateway_kind %q", ErrInvalidMCPProfile, p.GatewayKind)
	}

	parsed, err := url.Parse(p.GatewayEndpoint)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%w: gateway_endpoint %q must be a valid http or https URL", ErrInvalidMCPProfile, p.GatewayEndpoint)
	}

	return nil
}

// AllowsTool reports whether toolName is permitted by AllowedTools.
// An empty allowlist fails closed (denies every tool); include "*" explicitly
// to allow all tools on the gateway Virtual Key.
func (p *MCPProfile) AllowsTool(toolName string) bool {
	tool := strings.TrimSpace(toolName)
	if tool == "" || !p.Enabled {
		return false
	}

	return matchesAnyPattern(p.AllowedTools, tool)
}

// RequiresApproval reports whether toolName must pass a GoAgent GovernedAction
// approval gate before execution.
func (p *MCPProfile) RequiresApproval(toolName string) bool {
	tool := strings.TrimSpace(toolName)
	if tool == "" {
		return false
	}

	return matchesAnyPattern(p.ApprovalRequiredTools, tool)
}

// InjectRunMetadata writes the standardized agentos.mcp.* keys into metadata
// (returning a fresh map if metadata is nil) so any HTTP/gRPC/Temporal/DSH
// backend receives the profile binding without custom wire changes.
func (p *MCPProfile) InjectRunMetadata(metadata map[string]string) (map[string]string, error) {
	policyBytes, err := json.Marshal(MCPPolicySummary{
		AllowedTools:          p.AllowedTools,
		ApprovalRequiredTools: p.ApprovalRequiredTools,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal mcp policy: %w", err)
	}

	out := make(map[string]string, len(metadata)+5) //nolint:mnd // five standardized agentos.mcp.* keys
	maps.Copy(out, metadata)

	out[MCPMetaProfileID] = p.ProfileID
	out[MCPMetaGatewayKind] = string(p.GatewayKind)
	out[MCPMetaGatewayEndpoint] = p.GatewayEndpoint
	out[MCPMetaPolicyJSON] = string(policyBytes)

	if p.VirtualKeyRef != "" {
		out[MCPMetaVirtualKeyRef] = p.VirtualKeyRef
	}

	return out, nil
}

func normalizeToolPatterns(patterns []string) []string {
	if len(patterns) == 0 {
		return []string{}
	}

	seen := make(map[string]struct{}, len(patterns))
	out := make([]string, 0, len(patterns))

	for _, raw := range patterns {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}

		if _, exists := seen[trimmed]; exists {
			continue
		}

		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}

	return out
}

func matchesAnyPattern(patterns []string, tool string) bool {
	for _, pattern := range patterns {
		if pattern == "*" || pattern == tool {
			return true
		}

		if matched, err := path.Match(pattern, tool); err == nil && matched {
			return true
		}
	}

	return false
}
