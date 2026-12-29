package v1

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	mcppkg "github.com/TekkenSteve/GoAgent/internal/usecase/mcp"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/gofiber/fiber/v2"
)

type stubMCPProfileService struct {
	profile  entity.MCPProfile
	decision mcppkg.ToolEvaluationDecision
}

func (s *stubMCPProfileService) Upsert(_ context.Context, profile *entity.MCPProfile) (entity.MCPProfile, error) {
	if err := profile.Validate(); err != nil {
		return entity.MCPProfile{}, err
	}

	s.profile = *profile

	return s.profile, nil
}

func (s *stubMCPProfileService) Get(_ context.Context, _, _, _ string) (entity.MCPProfile, error) {
	return s.profile, nil
}

func (s *stubMCPProfileService) List(_ context.Context, _ entity.MCPProfileListFilter) ([]entity.MCPProfile, error) {
	return []entity.MCPProfile{s.profile}, nil
}

func (s *stubMCPProfileService) Delete(_ context.Context, _, _, _ string) error {
	return nil
}

func (s *stubMCPProfileService) ResolveForRun(_ context.Context, _ agentoscore.Principal, _ agentoscore.TenantScope, _, _ string) (entity.MCPProfile, error) {
	return s.profile, nil
}

func (s *stubMCPProfileService) EvaluateToolCall(_ context.Context, _ agentoscore.Principal, _ agentoscore.TenantScope, _ *mcppkg.ToolEvaluationRequest) (mcppkg.ToolEvaluationDecision, error) {
	return s.decision, nil
}

type captureRunRuntime struct {
	agentos.Runtime
	lastSpec *agentos.RunSpec
}

func (c *captureRunRuntime) Start(_ context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	cp := *spec
	c.lastSpec = &cp

	return agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}, nil
}

func newTestMCPApp(t *testing.T, svc MCPProfileService, rt agentos.Runtime) *fiber.App {
	t.Helper()

	app := fiber.New()
	withTestPrincipal(t, app)
	NewRoutes(app.Group("/v1"), logger.New("error"), nil, nil, nil, rt, nil, nil, nil, authz.TenantAuthorizer{}, WithMCPProfiles(svc))

	return app
}

func doJSONRequest(t *testing.T, app *fiber.App, method, path, body string) (statusCode int, rawBody []byte) {
	t.Helper()

	req := httptest.NewRequestWithContext(context.Background(), method, path, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}

	defer func() { _ = resp.Body.Close() }()

	var buf bytes.Buffer
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read response body: %v", err)
	}

	return resp.StatusCode, buf.Bytes()
}

func TestAgentOSMCPProfilesAndRunDispatchInjection(t *testing.T) {
	t.Parallel()

	svc := &stubMCPProfileService{
		decision: mcppkg.ToolEvaluationDecision{
			ProfileID:        "bifrost-soc",
			ToolName:         "edr.isolate_host",
			Allowed:          true,
			RequiresApproval: true,
			GovernedAction: &agentosprocess.GovernedActionStatus{
				ActionID:       "act-1",
				LifecycleState: "waiting_approval",
			},
		},
	}
	rt := &captureRunRuntime{}
	app := newTestMCPApp(t, svc, rt)

	upsertBody := `{"profile_id":"bifrost-soc","project_id":"soc","name":"Bifrost SOC","gateway_endpoint":"http://bifrost:8080/mcp","virtual_key_ref":"vk-soc","allowed_tools":["siem.*","edr.isolate_host"],"approval_required_tools":["edr.isolate_host"]}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/mcp/profiles", upsertBody); status != http.StatusOK {
		t.Fatalf("upsert status = %d, want 200", status)
	}

	startBody := `{"run_id":"run-1","project_id":"soc","mcp_profile_id":"bifrost-soc","backend":{"kind":"http","name":"python-soc"},"user_message":"triage alert"}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/runs", startBody); status != http.StatusAccepted {
		t.Fatalf("start run status = %d, want 202", status)
	}

	if rt.lastSpec == nil || rt.lastSpec.Metadata[entity.MCPMetaGatewayEndpoint] != "http://bifrost:8080/mcp" {
		t.Fatalf("expected mcp metadata injected into RunSpec, got %+v", rt.lastSpec)
	}

	evalBody := `{"project_id":"soc","tool_name":"edr.isolate_host","request_approval":true}`

	status, raw := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/mcp/profiles/bifrost-soc/evaluate", evalBody)
	if status != http.StatusAccepted {
		t.Fatalf("evaluate status = %d, want 202", status)
	}

	var decoded response.AgentOSMCPToolEvaluation
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode evaluation response: %v", err)
	}

	if !decoded.RequiresApproval || decoded.GovernedAction == nil || decoded.GovernedAction.ActionID != "act-1" {
		t.Fatalf("unexpected evaluation payload: %+v", decoded)
	}
}
