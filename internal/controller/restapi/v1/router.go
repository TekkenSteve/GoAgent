package v1

import (
	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosplatform "github.com/TekkenSteve/GoAgent/agentos/platform"
	"github.com/TekkenSteve/GoAgent/internal/usecase"
	"github.com/TekkenSteve/GoAgent/internal/usecase/eventing"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/go-playground/validator/v10"
	"github.com/gofiber/fiber/v2"
)

// RouteOption attaches optional control-plane surfaces onto v1 routes without
// growing NewRoutes's positional argument list.
type RouteOption func(*V1)

// WithUsageFacts enables POST/GET /v1/agentos/usage-facts for immutable LLM
// usage evidence reported by Bifrost or external agent runtimes.
func WithUsageFacts(svc UsageFactService) RouteOption {
	return func(v *V1) {
		v.usageFacts = svc
	}
}

// WithMCPProfiles enables /v1/agentos/mcp/profiles CRUD, policy evaluation, and
// mcp_profile_id resolution on POST /v1/agentos/runs.
func WithMCPProfiles(svc MCPProfileService) RouteOption {
	return func(v *V1) {
		v.mcpProfiles = svc
	}
}

// WithSkillHub enables /v1/agentos/catalog/skills/* publishing, .agpkg imports,
// bindings, rollback, next-turn manifest resolution, blob downloads, and
// automatic run metadata injection.
func WithSkillHub(svc SkillHubService) RouteOption {
	return func(v *V1) {
		v.skillHub = svc
	}
}

// WithChannels enables /v1/agentos/channels/* IM Center governance, group/DM
// bindings, fail-closed inbound routing, approval callbacks, and audit reports.
func WithChannels(svc ChannelService) RouteOption {
	return func(v *V1) {
		v.channels = svc
	}
}

// NewRoutes registers all v1 API routes under the given router group.
// Matches go-clean-template pattern: single entry point, all usecase interfaces
// passed as parameters, all route groups registered inside.
func NewRoutes(apiV1Group fiber.Router, l logger.Interface,
	cancelWorkflow CancelWorkflowFn, signalWorkflow SignalWorkflowFn,
	m usecase.TemplateManager,
	eventIngest *eventing.Service,
	agentOSRuntime agentos.Runtime,
	planRuntime agentos.PlanRuntime,
	platformRuntime agentosplatform.Runtime,
	runEventReader RunEventReader,
	authorizer agentoscore.Authorizer,
	options ...RouteOption,
) {
	r := newV1(l, cancelWorkflow, signalWorkflow, eventIngest, agentOSRuntime, planRuntime, platformRuntime, runEventReader, authorizer, options...)
	registerTemplateRoutes(apiV1Group, m, l)
	registerAgentOSRoutes(apiV1Group, r, eventIngest, agentOSRuntime, planRuntime, platformRuntime, runEventReader)
}

func newV1(
	l logger.Interface,
	cancelWorkflow CancelWorkflowFn,
	signalWorkflow SignalWorkflowFn,
	eventIngest *eventing.Service,
	agentOSRuntime agentos.Runtime,
	planRuntime agentos.PlanRuntime,
	platformRuntime agentosplatform.Runtime,
	runEventReader RunEventReader,
	authorizer agentoscore.Authorizer,
	options ...RouteOption,
) *V1 {
	v := &V1{
		l:              l,
		v:              validator.New(validator.WithRequiredStructEnabled()),
		cancelWorkflow: cancelWorkflow, signalWorkflow: signalWorkflow,
		eventIngest:     eventIngest,
		agentOSRuntime:  agentOSRuntime,
		planRuntime:     planRuntime,
		platformRuntime: platformRuntime,
		runEventReader:  runEventReader,
		authorizer:      authorizer,
	}

	for _, opt := range options {
		if opt != nil {
			opt(v)
		}
	}

	return v
}

func registerTemplateRoutes(apiV1Group fiber.Router, m usecase.TemplateManager, l logger.Interface) {
	if m != nil {
		tpl := &templateHandler{m: m, l: l}
		tplGroup := apiV1Group.Group("/templates")
		tplGroup.Post("/import", tpl.importYAML)
		tplGroup.Get("/", tpl.list)
		tplGroup.Get("/:template_id", tpl.get)
		tplGroup.Delete("/:template_id", tpl.delete)
	}
}

func registerAgentOSRoutes(
	apiV1Group fiber.Router,
	r *V1,
	eventIngest *eventing.Service,
	agentOSRuntime agentos.Runtime,
	planRuntime agentos.PlanRuntime,
	platformRuntime agentosplatform.Runtime,
	runEventReader RunEventReader,
) {
	registerAgentOSRunRoutes(apiV1Group, r, eventIngest, agentOSRuntime, runEventReader)
	registerAgentOSPlanRoutes(apiV1Group, r, planRuntime)
	registerAgentOSProcessPlatformRoutes(apiV1Group, r, platformRuntime)

	if r.usageFacts != nil {
		apiV1Group.Post("/agentos/usage-facts", r.recordAgentOSUsageFact)
		apiV1Group.Get("/agentos/usage-facts/:fact_id", r.getAgentOSUsageFact)
	}

	if r.mcpProfiles != nil {
		apiV1Group.Post("/agentos/mcp/profiles", r.upsertAgentOSMCPProfile)
		apiV1Group.Get("/agentos/mcp/profiles", r.listAgentOSMCPProfiles)
		apiV1Group.Get("/agentos/mcp/profiles/:profile_id", r.getAgentOSMCPProfile)
		apiV1Group.Delete("/agentos/mcp/profiles/:profile_id", r.deleteAgentOSMCPProfile)
		apiV1Group.Post("/agentos/mcp/profiles/:profile_id/evaluate", r.evaluateAgentOSMCPTool)
	}

	if r.skillHub != nil {
		apiV1Group.Post("/agentos/catalog/skills/releases", r.publishAgentOSSkillRelease)
		apiV1Group.Post("/agentos/catalog/skills/import", r.importAgentOSSkillAgpkg)
		apiV1Group.Get("/agentos/catalog/skills", r.listAgentOSSkillPackages)
		apiV1Group.Put("/agentos/catalog/skills/bindings", r.upsertAgentOSSkillBinding)
		apiV1Group.Post("/agentos/catalog/skills/bindings/:binding_id/rollback", r.rollbackAgentOSSkillBinding)
		apiV1Group.Get("/agentos/catalog/skills/manifest", r.resolveAgentOSSkillManifest)
		apiV1Group.Get("/agentos/catalog/skills/blobs/:sha256", r.downloadAgentOSSkillBlob)
	}

	if r.channels != nil {
		apiV1Group.Post("/agentos/channels/instances", r.upsertAgentOSChannelInstance)
		apiV1Group.Get("/agentos/channels/instances", r.listAgentOSChannelInstances)
		apiV1Group.Put("/agentos/channels/bindings", r.upsertAgentOSChannelBinding)
		apiV1Group.Get("/agentos/channels/bindings", r.listAgentOSChannelBindings)
		apiV1Group.Delete("/agentos/channels/bindings/:binding_id", r.deleteAgentOSChannelBinding)
		apiV1Group.Post("/agentos/channels/inbound", r.handleAgentOSChannelInbound)
		apiV1Group.Post("/agentos/channels/approvals/callback", r.handleAgentOSChannelApprovalCallback)
		apiV1Group.Get("/agentos/channels/audits", r.listAgentOSChannelAudits)
	}
}

func registerAgentOSRunRoutes(apiV1Group fiber.Router, r *V1, eventIngest *eventing.Service, agentOSRuntime agentos.Runtime, runEventReader RunEventReader) {
	if eventIngest != nil {
		apiV1Group.Post("/agentos/runs/:run_id/events", r.ingestAgentOSEvent)
	}

	if agentOSRuntime != nil {
		apiV1Group.Post("/agentos/runs", r.startAgentOSRun)
		apiV1Group.Get("/agentos/runs/:run_id/status", r.statusAgentOSRun)
		apiV1Group.Get("/agentos/runs/:run_id/attempts", r.listAgentOSRunAttempts)
		apiV1Group.Get("/agentos/runs/:run_id/commands", r.listAgentOSRunCommands)
		apiV1Group.Post("/agentos/runs/:run_id/signals", r.signalAgentOSRun)
		apiV1Group.Post("/agentos/runs/:run_id/control", r.controlAgentOSRun)
	}

	if runEventReader != nil {
		apiV1Group.Get("/agentos/runs/:run_id/events/history", r.listAgentOSRunEvents)
	}
}

func registerAgentOSPlanRoutes(apiV1Group fiber.Router, r *V1, planRuntime agentos.PlanRuntime) {
	apiV1Group.Get("/agentos/plans/schemas/:kind", r.agentOSPlanSchema)
	apiV1Group.Get("/agentos/plans/author", r.agentOSPlanAuthor)

	if planRuntime != nil {
		apiV1Group.Post("/agentos/plans", r.startAgentOSPlan)
		apiV1Group.Get("/agentos/plans/:plan_id/status", r.statusAgentOSPlan)
		apiV1Group.Get("/agentos/plans/:plan_id/description", r.describeAgentOSPlan)
		apiV1Group.Get("/agentos/plans/:plan_id/console", r.agentOSPlanConsole)
		apiV1Group.Post("/agentos/plans/:plan_id/signals", r.signalAgentOSPlan)
		apiV1Group.Post("/agentos/plans/:plan_id/control", r.controlAgentOSPlan)
		apiV1Group.Get("/agentos/plans/:plan_id/events/history", r.listAgentOSPlanEvents)
		apiV1Group.Get("/agentos/plans/:plan_id/debug/traces", r.listAgentOSPlanDebugTraces)
		apiV1Group.Get("/agentos/plans/:plan_id/events", r.streamAgentOSPlanEvents)
		apiV1Group.Get("/agentos/plans/:plan_id/audits", r.listAgentOSPlanAudits)
		apiV1Group.Get("/agentos/plans/:plan_id/artifacts", r.listAgentOSPlanArtifacts)
		apiV1Group.Get("/agentos/plans/:plan_id/artifacts/:artifact_id", r.getAgentOSPlanArtifact)
	}
}

func registerAgentOSProcessPlatformRoutes(apiV1Group fiber.Router, r *V1, platformRuntime agentosplatform.Runtime) {
	if platformRuntime != nil {
		apiV1Group.Post("/agentos/processes", r.startAgentOSProcess)
		apiV1Group.Get("/agentos/processes", r.listAgentOSProcesses)
		apiV1Group.Get("/agentos/processes/:process_id/status", r.statusAgentOSProcess)
		apiV1Group.Get("/agentos/processes/:process_id", r.describeAgentOSProcess)

		apiV1Group.Post("/agentos/ledger", r.appendAgentOSLedgerEntry)
		apiV1Group.Get("/agentos/ledger", r.listAgentOSLedgerEntries)

		apiV1Group.Post("/agentos/actions", r.requestAgentOSAction)
		apiV1Group.Get("/agentos/actions", r.listAgentOSActions)
		apiV1Group.Get("/agentos/actions/:action_id", r.statusAgentOSAction)
		apiV1Group.Post("/agentos/actions/:action_id/dry-run", r.recordAgentOSActionDryRun)
		apiV1Group.Post("/agentos/actions/:action_id/approval", r.resolveAgentOSActionApproval)
		apiV1Group.Post("/agentos/actions/:action_id/execution", r.completeAgentOSAction)
		apiV1Group.Post("/agentos/actions/:action_id/cancel", r.cancelAgentOSAction)

		apiV1Group.Post("/agentos/worksets", r.startAgentOSWorkset)
		apiV1Group.Get("/agentos/worksets", r.listAgentOSWorksets)
		apiV1Group.Get("/agentos/worksets/:workset_id", r.statusAgentOSWorkset)

		apiV1Group.Get("/agentos/resources", r.getOrListAgentOSResources)
	}
}
