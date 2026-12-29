package v1

import (
	"context"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosplatform "github.com/TekkenSteve/GoAgent/agentos/platform"
	"github.com/TekkenSteve/GoAgent/internal/usecase/eventing"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/go-playground/validator/v10"
)

// CancelWorkflowFn cancels a remote workflow by its workflow ID.
// Set by app.go when Temporal is available; nil for in-process mode.
type CancelWorkflowFn func(ctx context.Context, workflowID string) error

// SignalWorkflowFn sends a named signal with payload to a running workflow.
// Set by app.go when Temporal is available; nil for in-process mode.
type SignalWorkflowFn func(ctx context.Context, workflowID, signalName string, arg any) error

// V1 -.
type V1 struct {
	l logger.Interface
	v *validator.Validate

	eventIngest     *eventing.Service
	cancelWorkflow  CancelWorkflowFn // non-nil only when running with Temporal
	signalWorkflow  SignalWorkflowFn // non-nil only when running with Temporal
	agentOSRuntime  agentos.Runtime
	planRuntime     agentos.PlanRuntime
	platformRuntime agentosplatform.Runtime
	runEventReader  RunEventReader
	usageFacts      UsageFactService
	mcpProfiles     MCPProfileService
	skillHub        SkillHubService
	channels        ChannelService
	// authorizer decides whether the authenticated principal may act on the
	// object a request addresses. Never nil in an assembled router.
	authorizer agentoscore.Authorizer
}
