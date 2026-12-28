package mcp_test

import (
	"context"
	"errors"
	"testing"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	mcppkg "github.com/TekkenSteve/GoAgent/internal/usecase/mcp"
)

type memMCPStore struct {
	profiles map[string]entity.MCPProfile
}

func newMemMCPStore() *memMCPStore {
	return &memMCPStore{profiles: make(map[string]entity.MCPProfile)}
}

func (m *memMCPStore) key(accountID, projectID, profileID string) string {
	return accountID + "/" + projectID + "/" + profileID
}

func (m *memMCPStore) UpsertMCPProfile(_ context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error) {
	cp := *profile
	m.profiles[m.key(cp.AccountID, cp.ProjectID, cp.ProfileID)] = cp

	return cp, nil
}

func (m *memMCPStore) GetMCPProfile(_ context.Context, accountID, projectID, profileID string) (entity.MCPProfile, error) {
	p, ok := m.profiles[m.key(accountID, projectID, profileID)]
	if !ok {
		return entity.MCPProfile{}, entity.ErrMCPProfileNotFound
	}

	return p, nil
}

func (m *memMCPStore) ListMCPProfiles(_ context.Context, filter entity.MCPProfileListFilter) ([]entity.MCPProfile, error) {
	var out []entity.MCPProfile

	for k := range m.profiles {
		p := m.profiles[k]
		if p.AccountID != filter.AccountID || p.ProjectID != filter.ProjectID {
			continue
		}

		if filter.OnlyEnabled && !p.Enabled {
			continue
		}

		out = append(out, p)
	}

	return out, nil
}

func (m *memMCPStore) DeleteMCPProfile(_ context.Context, accountID, projectID, profileID string) error {
	k := m.key(accountID, projectID, profileID)
	if _, ok := m.profiles[k]; !ok {
		return entity.ErrMCPProfileNotFound
	}

	delete(m.profiles, k)

	return nil
}

type stubRelationStore struct {
	written []authz.Tuple
	deleted []authz.Tuple
	allowed bool
}

func (s *stubRelationStore) Check(_ context.Context, _ authz.Tuple) (bool, error) {
	return s.allowed, nil
}

func (s *stubRelationStore) ListObjects(_ context.Context, _, _, _ string) ([]string, error) {
	return nil, nil
}

func (s *stubRelationStore) WriteTuples(_ context.Context, writes, deletes []authz.Tuple) error {
	s.written = append(s.written, writes...)
	s.deleted = append(s.deleted, deletes...)

	return nil
}

type stubGovernance struct {
	lastSpec *agentosprocess.GovernedActionSpec
}

func (g *stubGovernance) RequestAction(_ context.Context, spec *agentosprocess.GovernedActionSpec) (agentosprocess.GovernedActionStatus, error) {
	cp := *spec
	g.lastSpec = &cp

	return agentosprocess.GovernedActionStatus{
		ActionID:       spec.ActionID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		Kind:           spec.Kind,
		LifecycleState: "waiting_approval",
		ApprovalState:  "pending",
	}, nil
}

func TestServiceUpsertSyncsOpenFGATuplesAndDeletesCleanly(t *testing.T) {
	t.Parallel()

	relations := &stubRelationStore{allowed: true}
	svc := mcppkg.NewService(newMemMCPStore(), mcppkg.WithRelationStore(relations))

	profile := entity.MCPProfile{
		ProfileID:             "bifrost-soc",
		AccountID:             "acct-1",
		ProjectID:             "soc",
		Name:                  "Bifrost SOC",
		GatewayEndpoint:       "http://bifrost:8080/mcp",
		VirtualKeyRef:         "vk-soc",
		AllowedTools:          []string{"siem.*", "edr.isolate_host"},
		ApprovalRequiredTools: []string{"edr.isolate_host"},
		Enabled:               true,
	}

	if _, err := svc.Upsert(context.Background(), &profile); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	if len(relations.written) != 2 {
		t.Fatalf("written tuples = %d, want 2 (account + project)", len(relations.written))
	}

	if err := svc.Delete(context.Background(), "acct-1", "soc", "bifrost-soc"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if len(relations.deleted) != 2 {
		t.Fatalf("deleted tuples = %d, want 2", len(relations.deleted))
	}
}

func seedMCPTestService(t *testing.T, gov *stubGovernance) (*mcppkg.Service, agentoscore.Principal, agentoscore.TenantScope) {
	t.Helper()

	svc := mcppkg.NewService(newMemMCPStore(), mcppkg.WithGovernance(gov), mcppkg.WithAuthorizer(authz.TenantAuthorizer{}))
	profile := entity.MCPProfile{
		ProfileID:             "bifrost-soc",
		AccountID:             "acct-1",
		ProjectID:             "soc",
		Name:                  "Bifrost SOC",
		GatewayEndpoint:       "http://bifrost:8080/mcp",
		AllowedTools:          []string{"siem.*", "edr.isolate_host"},
		ApprovalRequiredTools: []string{"edr.isolate_host"},
		Enabled:               true,
	}

	if _, err := svc.Upsert(context.Background(), &profile); err != nil {
		t.Fatalf("Upsert: %v", err)
	}

	principal, err := agentoscore.NewPrincipal("acct-1", "alice", agentoscore.PrincipalSourceJWT)
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}

	scope, err := agentoscore.NewTenantScope("acct-1", "soc")
	if err != nil {
		t.Fatalf("NewTenantScope: %v", err)
	}

	return svc, principal, scope
}

func TestServiceEvaluateToolCallAllowAndDeny(t *testing.T) {
	t.Parallel()

	svc, principal, scope := seedMCPTestService(t, &stubGovernance{})

	ro, err := svc.EvaluateToolCall(context.Background(), principal, scope, &mcppkg.ToolEvaluationRequest{
		ProfileID: "bifrost-soc",
		ToolName:  "siem.query_logs",
	})
	if err != nil || !ro.Allowed || ro.RequiresApproval {
		t.Fatalf("read-only decision = (%+v, %v), want allowed without approval", ro, err)
	}

	denied, err := svc.EvaluateToolCall(context.Background(), principal, scope, &mcppkg.ToolEvaluationRequest{
		ProfileID: "bifrost-soc",
		ToolName:  "db.drop_table",
	})
	if err != nil || denied.Allowed {
		t.Fatalf("denied decision = (%+v, %v), want allowed=false", denied, err)
	}
}

func TestServiceEvaluateToolCallHighRiskTriggersGovernedAction(t *testing.T) {
	t.Parallel()

	gov := &stubGovernance{}
	svc, principal, scope := seedMCPTestService(t, gov)

	highRisk, err := svc.EvaluateToolCall(context.Background(), principal, scope, &mcppkg.ToolEvaluationRequest{
		ProfileID:       "bifrost-soc",
		ToolName:        "edr.isolate_host",
		RunID:           "run-99",
		ActionID:        "act-isolate-99",
		RequestApproval: true,
	})
	if err != nil || !highRisk.Allowed || !highRisk.RequiresApproval || highRisk.GovernedAction == nil {
		t.Fatalf("high-risk decision = (%+v, %v)", highRisk, err)
	}

	if gov.lastSpec == nil || !gov.lastSpec.ApprovalRequired || gov.lastSpec.Metadata["agentos.run_id"] != "run-99" {
		t.Fatalf("unexpected governed action spec: %+v", gov.lastSpec)
	}
}

func TestServiceResolveForRunRejectsDisabledProfile(t *testing.T) {
	t.Parallel()

	svc, principal, scope := seedMCPTestService(t, &stubGovernance{})
	disabled := entity.MCPProfile{
		ProfileID:       "bifrost-soc",
		AccountID:       "acct-1",
		ProjectID:       "soc",
		Name:            "Bifrost SOC",
		GatewayEndpoint: "http://bifrost:8080/mcp",
		Enabled:         false,
	}

	if _, err := svc.Upsert(context.Background(), &disabled); err != nil {
		t.Fatalf("Upsert disabled: %v", err)
	}

	if _, err := svc.ResolveForRun(context.Background(), principal, scope, "bifrost-soc", "python-soc"); !errors.Is(err, entity.ErrMCPProfileDisabled) {
		t.Fatalf("ResolveForRun disabled error = %v, want ErrMCPProfileDisabled", err)
	}
}
