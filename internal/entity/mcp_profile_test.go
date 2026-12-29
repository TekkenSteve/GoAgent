package entity

import (
	"encoding/json"
	"errors"
	"testing"
)

func sampleMCPProfile() MCPProfile {
	return MCPProfile{
		ProfileID:             "soc-bifrost-prod",
		AccountID:             "acct-1",
		ProjectID:             "soc-prod",
		Name:                  "SOC Production MCP",
		GatewayEndpoint:       "http://bifrost:8080/mcp",
		VirtualKeyRef:         "vk_soc_prod",
		AllowedTools:          []string{"siem.*", "edr.get_host", "edr.isolate_host", "siem.*"},
		ApprovalRequiredTools: []string{"edr.isolate_*", "firewall.block_ip"},
		Enabled:               true,
	}
}

func TestMCPProfileValidateAndPolicyMatching(t *testing.T) {
	t.Parallel()

	profile := sampleMCPProfile()
	if err := profile.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	if profile.GatewayKind != MCPGatewayBifrost || len(profile.AllowedTools) != 3 {
		t.Fatalf("unexpected normalized profile: kind=%q allowed=%v", profile.GatewayKind, profile.AllowedTools)
	}

	if !profile.AllowsTool("siem.query_logs") || !profile.AllowsTool("edr.isolate_host") || profile.AllowsTool("billing.refund") {
		t.Fatal("unexpected AllowsTool policy evaluation")
	}

	if !profile.RequiresApproval("edr.isolate_host") || profile.RequiresApproval("siem.query_logs") {
		t.Fatal("unexpected RequiresApproval policy evaluation")
	}
}

func TestMCPProfileInjectRunMetadata(t *testing.T) {
	t.Parallel()

	profile := sampleMCPProfile()
	if err := profile.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	meta, err := profile.InjectRunMetadata(map[string]string{"existing": "1"})
	if err != nil {
		t.Fatalf("InjectRunMetadata: %v", err)
	}

	if meta[MCPMetaProfileID] != "soc-bifrost-prod" || meta[MCPMetaGatewayEndpoint] != "http://bifrost:8080/mcp" || meta[MCPMetaVirtualKeyRef] != "vk_soc_prod" {
		t.Fatalf("unexpected injected metadata: %+v", meta)
	}

	var summary MCPPolicySummary
	if err := json.Unmarshal([]byte(meta[MCPMetaPolicyJSON]), &summary); err != nil {
		t.Fatalf("unmarshal policy_json: %v", err)
	}

	if len(summary.AllowedTools) != 3 || len(summary.ApprovalRequiredTools) != 2 {
		t.Fatalf("unexpected policy summary: %+v", summary)
	}
}

func TestMCPProfileRejectsInvalidInputsAndFailsClosed(t *testing.T) {
	t.Parallel()

	bad := MCPProfile{
		ProfileID:       "p1",
		AccountID:       "acct-1",
		ProjectID:       "proj-1",
		Name:            "Bad Endpoint",
		GatewayEndpoint: "ftp://bifrost/mcp",
	}

	if err := bad.Validate(); !errors.Is(err, ErrInvalidMCPProfile) {
		t.Fatalf("Validate error = %v, want ErrInvalidMCPProfile", err)
	}

	emptyAllowlist := MCPProfile{Enabled: true}
	if emptyAllowlist.AllowsTool("siem.query_logs") {
		t.Fatal("empty allowlist must fail closed")
	}

	disabled := MCPProfile{Enabled: false, AllowedTools: []string{"*"}}
	if disabled.AllowsTool("siem.query_logs") {
		t.Fatal("disabled profile must fail closed")
	}
}
