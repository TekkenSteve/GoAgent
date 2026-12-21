package v1

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1/response"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	channelpkg "github.com/TekkenSteve/GoAgent/internal/usecase/channel"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/gofiber/fiber/v2"
)

type stubChannelService struct{}

func (stubChannelService) UpsertInstance(_ context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error) {
	return *inst, nil
}

func (stubChannelService) ListInstances(_ context.Context, _, _ string) ([]entity.ChannelInstance, error) {
	return []entity.ChannelInstance{{InstanceID: "feishu-1", Platform: entity.ChannelPlatformFeishu, BotName: "SOC Bot", Enabled: true}}, nil
}

func (stubChannelService) UpsertBinding(_ context.Context, b *entity.ChannelBinding) (entity.ChannelBinding, error) {
	return *b, nil
}

func (stubChannelService) ListBindings(_ context.Context, _, _, _ string) ([]entity.ChannelBinding, error) {
	return []entity.ChannelBinding{{BindingID: "b-1", InstanceID: "feishu-1", ChatScope: "group", ExternalChatID: "oc_1"}}, nil
}

func (stubChannelService) DeleteBinding(_ context.Context, _, _, _ string) error { return nil }

func (stubChannelService) HandleInbound(_ context.Context, _ agentoscore.Principal, _ *channelpkg.InboundMessage) (channelpkg.InboundResult, error) {
	return channelpkg.InboundResult{
		Decision:     entity.ChannelDecisionDispatched,
		BindingID:    "b-1",
		ThreadID:     "thread-im-1",
		RunID:        "im-run-1",
		AuditEventID: "cha-1",
	}, nil
}

func (stubChannelService) HandleApprovalCallback(_ context.Context, _ agentoscore.Principal, req *channelpkg.ApprovalCallbackRequest) (channelpkg.ApprovalCallbackResult, error) {
	return channelpkg.ApprovalCallbackResult{
		Decision:     entity.ChannelDecisionApprovalApproved,
		AuditEventID: "cha-2",
		ActionStatus: agentosprocess.GovernedActionStatus{ActionID: req.ActionID, LifecycleState: "ready", ApprovalState: "approved"},
	}, nil
}

func (stubChannelService) ListAudits(_ context.Context, _, _, _, _ string, _ int) (channelpkg.AuditReport, error) {
	return channelpkg.AuditReport{
		CountsByDecision: map[string]int64{entity.ChannelDecisionDispatched: 1},
		Events:           []entity.ChannelAuditEvent{{EventID: "cha-1", Decision: entity.ChannelDecisionDispatched}},
	}, nil
}

func TestChannelCenterRESTEndpoints(t *testing.T) {
	t.Parallel()

	app := fiber.New()
	withTestPrincipal(t, app)
	NewRoutes(app.Group("/v1"), logger.New("error"), nil, nil, nil, nil, nil, nil, nil, nil, authz.TenantAuthorizer{}, WithChannels(stubChannelService{}))

	instBody := `{"instance_id":"feishu-1","project_id":"soc","platform":"feishu","bot_name":"SOC Bot"}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/channels/instances", instBody); status != http.StatusOK {
		t.Fatalf("upsert instance status = %d, want 200", status)
	}

	bindBody := `{"binding_id":"b-1","project_id":"soc","instance_id":"feishu-1","chat_scope":"group","external_chat_id":"oc_1","target_backend_kind":"http","target_backend_name":"python-soc"}`
	if status, _ := doJSONRequest(t, app, http.MethodPut, "/v1/agentos/channels/bindings", bindBody); status != http.StatusOK {
		t.Fatalf("upsert binding status = %d, want 200", status)
	}

	inboundBody := `{"instance_id":"feishu-1","platform":"feishu","chat_scope":"group","external_chat_id":"oc_1","external_user_id":"ou_alice","text":"triage","mentioned_bot":true}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/channels/inbound", inboundBody); status != http.StatusAccepted {
		t.Fatalf("inbound status = %d, want 202", status)
	}

	cbBody := `{"binding_id":"b-1","action_id":"act-1","external_user_id":"ou_alice","approved":true}`
	if status, _ := doJSONRequest(t, app, http.MethodPost, "/v1/agentos/channels/approvals/callback", cbBody); status != http.StatusOK {
		t.Fatalf("approval callback status = %d, want 200", status)
	}

	status, raw := doJSONRequest(t, app, http.MethodGet, "/v1/agentos/channels/audits?project_id=soc", "")
	if status != http.StatusOK {
		t.Fatalf("audits status = %d, want 200", status)
	}

	var report response.AgentOSChannelAuditReport
	if err := json.Unmarshal(raw, &report); err != nil || report.CountsByDecision[entity.ChannelDecisionDispatched] != 1 {
		t.Fatalf("audits report = (%+v, %v)", report, err)
	}
}
