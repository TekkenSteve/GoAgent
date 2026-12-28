package channel_test

import (
	"context"
	"errors"
	"testing"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosprocess "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/entity"
	channelpkg "github.com/TekkenSteve/GoAgent/internal/usecase/channel"
)

type memChannelStore struct {
	instances map[string]entity.ChannelInstance
	bindings  map[string]entity.ChannelBinding
	links     map[string]entity.ChannelThreadLink
	audits    []entity.ChannelAuditEvent
}

func newMemChannelStore() *memChannelStore {
	return &memChannelStore{
		instances: make(map[string]entity.ChannelInstance),
		bindings:  make(map[string]entity.ChannelBinding),
		links:     make(map[string]entity.ChannelThreadLink),
	}
}

func (m *memChannelStore) UpsertChannelInstance(_ context.Context, inst *entity.ChannelInstance) (entity.ChannelInstance, error) {
	m.instances[inst.AccountID+"/"+inst.InstanceID] = *inst

	return *inst, nil
}

func (m *memChannelStore) GetChannelInstance(_ context.Context, accountID, instanceID string) (entity.ChannelInstance, error) {
	inst, ok := m.instances[accountID+"/"+instanceID]
	if !ok {
		return entity.ChannelInstance{}, entity.ErrChannelNotFound
	}

	return inst, nil
}

func (m *memChannelStore) ListChannelInstances(_ context.Context, accountID, projectID string) ([]entity.ChannelInstance, error) {
	var out []entity.ChannelInstance

	for k := range m.instances {
		inst := m.instances[k]
		if inst.AccountID == accountID && inst.ProjectID == projectID {
			out = append(out, inst)
		}
	}

	return out, nil
}

func (m *memChannelStore) UpsertChannelBinding(_ context.Context, b *entity.ChannelBinding) (entity.ChannelBinding, error) {
	m.bindings[b.AccountID+"/"+b.BindingID] = *b

	return *b, nil
}

func (m *memChannelStore) GetChannelBinding(_ context.Context, accountID, bindingID string) (entity.ChannelBinding, error) {
	b, ok := m.bindings[accountID+"/"+bindingID]
	if !ok {
		return entity.ChannelBinding{}, entity.ErrChannelNotFound
	}

	return b, nil
}

func (m *memChannelStore) ListChannelBindings(_ context.Context, accountID, projectID, _ string) ([]entity.ChannelBinding, error) {
	var out []entity.ChannelBinding

	for k := range m.bindings {
		b := m.bindings[k]
		if b.AccountID == accountID && b.ProjectID == projectID {
			out = append(out, b)
		}
	}

	return out, nil
}

func (m *memChannelStore) MatchChannelBindings(_ context.Context, accountID, instanceID, chatScope, externalChatID string) ([]entity.ChannelBinding, error) {
	var out []entity.ChannelBinding

	for k := range m.bindings {
		b := m.bindings[k]
		if !b.Enabled || b.AccountID != accountID || b.InstanceID != instanceID {
			continue
		}

		scopeOK := b.ChatScope == chatScope || b.ChatScope == entity.ChannelChatScopeAny
		chatOK := b.ExternalChatID == externalChatID || b.ExternalChatID == "*"

		if scopeOK && chatOK {
			out = append(out, b)
		}
	}

	return out, nil
}

func (m *memChannelStore) DeleteChannelBinding(_ context.Context, accountID, _, bindingID string) error {
	delete(m.bindings, accountID+"/"+bindingID)

	return nil
}

func (m *memChannelStore) GetChannelThreadLink(_ context.Context, accountID, instanceID, externalChatID, externalThreadID string) (entity.ChannelThreadLink, error) {
	link, ok := m.links[accountID+"/"+instanceID+"/"+externalChatID+"/"+externalThreadID]
	if !ok {
		return entity.ChannelThreadLink{}, entity.ErrChannelNotFound
	}

	return link, nil
}

func (m *memChannelStore) UpsertChannelThreadLink(_ context.Context, link *entity.ChannelThreadLink) (entity.ChannelThreadLink, error) {
	m.links[link.AccountID+"/"+link.InstanceID+"/"+link.ExternalChatID+"/"+link.ExternalThreadID] = *link

	return *link, nil
}

func (m *memChannelStore) InsertChannelAuditEvent(_ context.Context, evt *entity.ChannelAuditEvent) (entity.ChannelAuditEvent, error) {
	m.audits = append(m.audits, *evt)

	return *evt, nil
}

func (m *memChannelStore) ListChannelAuditEvents(_ context.Context, _, _, _, _ string, _ int) ([]entity.ChannelAuditEvent, error) {
	return m.audits, nil
}

func (m *memChannelStore) CountChannelAuditEventsByDecision(_ context.Context, _, _ string) (map[string]int64, error) {
	counts := make(map[string]int64)
	for i := range m.audits {
		counts[m.audits[i].Decision]++
	}

	return counts, nil
}

type fakeDispatcher struct {
	started  []agentos.RunSpec
	signaled []agentoscore.Signal
}

func (f *fakeDispatcher) Start(_ context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	f.started = append(f.started, *spec)

	return agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}, nil
}

func (f *fakeDispatcher) Signal(_ context.Context, _ agentos.RunRef, sig *agentoscore.Signal) error {
	f.signaled = append(f.signaled, *sig)

	return nil
}

type fakeApprovalResolver struct {
	lastDecision *agentosprocess.ActionApprovalDecision
}

func (f *fakeApprovalResolver) ResolveActionApproval(_ context.Context, ref agentosprocess.ActionRef, decision *agentosprocess.ActionApprovalDecision) (agentosprocess.GovernedActionStatus, error) {
	cp := *decision
	f.lastDecision = &cp

	return agentosprocess.GovernedActionStatus{
		ActionID:       ref.ActionID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		LifecycleState: "ready",
		ApprovalState:  "approved",
	}, nil
}

func setupChannelTestEnv(t *testing.T, rateLimitRPM int) (*channelpkg.Service, *fakeDispatcher, *fakeApprovalResolver, agentoscore.Principal) {
	t.Helper()

	store := newMemChannelStore()
	disp := &fakeDispatcher{}
	approvals := &fakeApprovalResolver{}

	svc := channelpkg.NewService(
		store,
		channelpkg.WithAuthorizer(authz.TenantAuthorizer{}),
		channelpkg.WithRunDispatcher(disp),
		channelpkg.WithApprovalResolver(approvals),
	)

	if _, err := svc.UpsertInstance(context.Background(), &entity.ChannelInstance{
		InstanceID:   "feishu-sec",
		AccountID:    "acct-1",
		ProjectID:    "soc",
		Platform:     entity.ChannelPlatformFeishu,
		BotName:      "SOC Bot",
		RateLimitRPM: rateLimitRPM,
		Enabled:      true,
	}); err != nil {
		t.Fatalf("UpsertInstance: %v", err)
	}

	if _, err := svc.UpsertBinding(context.Background(), &entity.ChannelBinding{
		BindingID:      "b-secops-group",
		AccountID:      "acct-1",
		ProjectID:      "soc",
		InstanceID:     "feishu-sec",
		ChatScope:      entity.ChannelChatScopeGroup,
		ExternalChatID: "oc_secops",
		ChannelTriggerPolicy: entity.ChannelTriggerPolicy{
			TriggerMode:    entity.ChannelTriggerMention,
			AllowedUserIDs: []string{"ou_alice"},
		},
		ChannelRouteTarget: entity.ChannelRouteTarget{
			TargetBackendKind: "http",
			TargetBackendName: "python-soc",
		},
		Enabled: true,
	}); err != nil {
		t.Fatalf("UpsertBinding: %v", err)
	}

	caller, err := agentoscore.NewPrincipal("acct-1", "koishi-gateway", agentoscore.PrincipalSourceGateway)
	if err != nil {
		t.Fatalf("NewPrincipal: %v", err)
	}

	return svc, disp, approvals, caller
}

func assertInboundError(t *testing.T, svc *channelpkg.Service, caller agentoscore.Principal, msg *channelpkg.InboundMessage, wantErr error) {
	t.Helper()

	if _, err := svc.HandleInbound(context.Background(), caller, msg); !errors.Is(err, wantErr) {
		t.Fatalf("HandleInbound(%s/%s) = %v, want %v", msg.ExternalChatID, msg.ExternalUserID, err, wantErr)
	}
}

func TestChannelInboundFailClosedAuthzRateLimitAndAudit(t *testing.T) {
	t.Parallel()

	svc, disp, _, caller := setupChannelTestEnv(t, 1)

	assertInboundError(t, svc, caller, &channelpkg.InboundMessage{
		InstanceID: "feishu-sec", Platform: "feishu", ChatScope: "group",
		ExternalChatID: "oc_unknown", ExternalUserID: "ou_alice", Text: "hi", MentionedBot: true,
	}, agentoscore.ErrForbidden)

	assertInboundError(t, svc, caller, &channelpkg.InboundMessage{
		InstanceID: "feishu-sec", Platform: "feishu", ChatScope: "group",
		ExternalChatID: "oc_secops", ExternalUserID: "ou_intruder", Text: "hi", MentionedBot: true,
	}, agentoscore.ErrForbidden)

	res, err := svc.HandleInbound(context.Background(), caller, &channelpkg.InboundMessage{
		EventID: "ev-1", InstanceID: "feishu-sec", Platform: "feishu", ChatScope: "group",
		ExternalChatID: "oc_secops", ExternalUserID: "ou_alice", Text: "investigate alert", MentionedBot: true,
	})
	if err != nil || res.Decision != entity.ChannelDecisionDispatched || len(disp.started) != 1 {
		t.Fatalf("allowed inbound = (%+v, %v), started=%d", res, err, len(disp.started))
	}

	assertInboundError(t, svc, caller, &channelpkg.InboundMessage{
		EventID: "ev-2", InstanceID: "feishu-sec", Platform: "feishu", ChatScope: "group",
		ExternalChatID: "oc_secops", ExternalUserID: "ou_alice", Text: "again", MentionedBot: true,
	}, entity.ErrChannelRateLimited)

	report, err := svc.ListAudits(context.Background(), "acct-1", "soc", "", "", 50)
	if err != nil {
		t.Fatalf("ListAudits: %v", err)
	}

	for _, decision := range []string{
		entity.ChannelDecisionDeniedUnbound,
		entity.ChannelDecisionDeniedAuthz,
		entity.ChannelDecisionDispatched,
		entity.ChannelDecisionDeniedRateLimit,
	} {
		if report.CountsByDecision[decision] != 1 {
			t.Fatalf("audit count[%s] = %d, want 1 (all=%+v)", decision, report.CountsByDecision[decision], report.CountsByDecision)
		}
	}
}

func TestChannelApprovalCallbackResolvesGovernedActionAndAudits(t *testing.T) {
	t.Parallel()

	svc, _, approvals, caller := setupChannelTestEnv(t, 60)

	// Stranger cannot approve via IM card.
	if _, err := svc.HandleApprovalCallback(context.Background(), caller, &channelpkg.ApprovalCallbackRequest{
		BindingID: "b-secops-group", ActionID: "act-9", ExternalUserID: "ou_stranger", Approved: true,
	}); !errors.Is(err, agentoscore.ErrForbidden) {
		t.Fatalf("stranger approval err = %v, want ErrForbidden", err)
	}

	// Authorized user approves -> resolves GovernedAction and appends audit event.
	res, err := svc.HandleApprovalCallback(context.Background(), caller, &channelpkg.ApprovalCallbackRequest{
		EventID: "cb-1", BindingID: "b-secops-group", ActionID: "act-9",
		ExternalUserID: "ou_alice", Approved: true, Reason: "confirmed in Feishu SOC group",
	})
	if err != nil || res.Decision != entity.ChannelDecisionApprovalApproved || approvals.lastDecision == nil || !approvals.lastDecision.Approved {
		t.Fatalf("approval callback = (%+v, %v), last=%+v", res, err, approvals.lastDecision)
	}
}
