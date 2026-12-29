package temporal

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	// PlanWorkflowName is the Temporal workflow type that executes AgentOS plans.
	PlanWorkflowName = "AgentOSPlanWorkflow"
	// PlanStatusQueryName is the Temporal query name that returns the plan's aggregate status.
	PlanStatusQueryName = "agentos.plan.status"
	// PlanSignalName is the Temporal signal name that delivers plan-level signals.
	PlanSignalName = "agentos.plan.signal"
	// PlanControlSignalName is the Temporal signal name that delivers plan control requests.
	PlanControlSignalName = "agentos.plan.control"
	// ValidatePlanActivityName is the Temporal activity name that validates a plan.
	ValidatePlanActivityName = "AgentOSValidatePlan"
	// ResolvePlanNodeInputActivityName is the Temporal activity name that resolves a plan node input.
	ResolvePlanNodeInputActivityName = "AgentOSResolvePlanNodeInput"
	// StartPlanNodeActivityName is the Temporal activity name that starts a plan node.
	StartPlanNodeActivityName = "AgentOSStartPlanNode"
	// StatusPlanNodeActivityName is the Temporal activity name that reads a plan node status.
	StatusPlanNodeActivityName = "AgentOSStatusPlanNode"
	// SignalPlanNodeActivityName is the Temporal activity name that signals a plan node.
	SignalPlanNodeActivityName = "AgentOSSignalPlanNode"
	// ControlPlanNodeActivityName is the Temporal activity name that sends control to a plan node.
	ControlPlanNodeActivityName = "AgentOSControlPlanNode"
	// PublishPlanArtifactsActivityName is the Temporal activity name that publishes plan artifacts.
	PublishPlanArtifactsActivityName = "AgentOSPublishPlanArtifacts"
	// EvaluatePlanExpansionActivityName is the Temporal activity name that evaluates a plan expansion.
	EvaluatePlanExpansionActivityName = "AgentOSEvaluatePlanExpansion"
	// PersistPlanStateActivityName is the Temporal activity name that persists plan state.
	PersistPlanStateActivityName = "AgentOSPersistPlanState"
)

const (
	planNodePollInterval       = 5 * time.Second
	defaultActivityTimeout     = 5 * time.Minute
	defaultActivityMaxAttempts = 3
	// defaultPlanParallelism and maxNexusPlanParallelism stay below Temporal's
	// hard limit of 30 concurrent in-flight Nexus operations per workflow.
	defaultPlanParallelism  = 25
	maxNexusPlanParallelism = 25
	// planSearchAttributesVersionMarker is the workflow.GetVersion marker that
	// gates lifecycle search-attribute upserts. Upserts emit history events, so
	// executions started before the marker replay without them; new executions
	// keep goagent.lifecycle_state fresh on every lifecycle transition.
	planSearchAttributesVersionMarker = "agentos-plan-search-attributes"
	// planNexusNodeRunsVersionMarker is the workflow.GetVersion marker that
	// gates Nexus-backed node execution. Executions started before the marker
	// replay with the activity start + status-poll commands already in their
	// histories and keep that path; new executions start nodes through the
	// Nexus run operation and observe completion as a durable promise instead
	// of per-tick status polling. Nodes without a live promise (started before
	// a continue-as-new, or by pre-marker executions) still poll, so the two
	// paths coexist safely while old histories drain.
	planNexusNodeRunsVersionMarker = "agentos-plan-nexus-node-runs"
	// planNodeNexusDefaultTimeout bounds Nexus-backed node runs whose policy
	// sets no timeout: Nexus operations require a schedule-to-close deadline.
	planNodeNexusDefaultTimeout = 24 * time.Hour
	// planNodePromiseWaitSlack widens the promise-settle wait beyond one poll
	// interval: the operation's own status poll timer is created after the
	// settle timer, so at an identical deadline the settle timer would fire
	// first and miss the completion it is waiting for.
	planNodePromiseWaitSlack = time.Second
	// planNodeNexusDrainTimeout bounds how long the plan Workflow waits for its
	// canceled Nexus operations to resolve before returning.
	planNodeNexusDrainTimeout = 30 * time.Second
	// planNodeNexusCancelGrace keeps the operation's schedule-to-close deadline
	// beyond the node timeout the plan enforces itself. If the operation
	// deadline fired first, the caller would abandon the operation and Nexus
	// would stop delivering the cancelation, leaving the handler running.
	planNodeNexusCancelGrace = 30 * time.Second
	// FAILED marks a run lifecycle state in which the run failed.
	FAILED = "failed"
	// CANCELED marks a run lifecycle state in which the run was canceled.
	CANCELED = "canceled"
)

type planWorkflowInput struct {
	Spec          agentos.RunPlanSpec   `json:"spec"`
	Status        agentos.RunPlanStatus `json:"status"`
	TaskQueues    agentfwTaskQueues     `json:"task_queues"`
	NexusEndpoint string                `json:"nexus_endpoint,omitempty"`
	// NexusPeers maps a peer town to the endpoint that reaches it, so a node
	// naming a peer runs in that town. Part of the input rather than a global:
	// a workflow may only read what it was given, and the mapping is deployment
	// policy that must stay fixed for the life of the execution.
	NexusPeers        map[string]string `json:"nexus_peers,omitempty"`
	WorkflowVersion   int               `json:"workflow_version"`
	Continued         bool              `json:"continued,omitempty"`
	ContinuationCount int32             `json:"continuation_count,omitempty"`
	IterationCount    int32             `json:"iteration_count,omitempty"`
	ExpansionCount    int32             `json:"expansion_count,omitempty"`
	ProcessedControls []string          `json:"processed_controls,omitempty"`
	ProcessedSignals  []string          `json:"processed_signals,omitempty"`
}

type agentfwTaskQueues struct {
	PlanActivity string `json:"plan_activity"`
}

// PlanWorkflow executes a cross-backend RunPlan using deterministic plan state
// and activity-backed backend I/O.
func PlanWorkflow(ctx workflow.Context, input *planWorkflowInput) (agentos.RunPlanStatus, error) {
	setup, err := newPlanWorkflowSetup(ctx, input)
	if err != nil {
		return agentos.RunPlanStatus{}, err
	}

	// Executions started before the search-attributes change replay without the
	// upserts, so their history stays identical; new executions keep the
	// lifecycle visible to operators on every transition.
	searchAttributesEnabled := workflow.GetVersion(ctx, planSearchAttributesVersionMarker, workflow.DefaultVersion, 1)
	lifecycleSync := newLifecycleSearchAttributeSync(searchAttributesEnabled, setup.Spec.PlanID)

	// Executions started before the Nexus change keep polling; new executions
	// start nodes through the Nexus run operation (durable completion promise).
	dispatchMode := planWorkflowDispatchMode(ctx)

	if err := registerPlanStatusQuery(ctx, &setup.State); err != nil {
		return setup.State.Status, err
	}

	controlCh := workflow.GetSignalChannel(ctx, PlanControlSignalName)
	signalCh := workflow.GetSignalChannel(ctx, PlanSignalName)
	activityCtx := newPlanWorkflowActivityContext(ctx, input.TaskQueues.PlanActivity)

	if !input.Continued {
		evt1 := agentosplan.StateEvent{Kind: agentosplan.EventPlanStarted}
		if err := applyPlanStateEvent(activityCtx, ctx, setup.Spec, &setup.State, &evt1); err != nil {
			return setup.State.Status, err
		}
	}

	validation, err := validatePlanAtStart(activityCtx, ctx, &setup, lifecycleSync, input.NexusPeers)
	if err != nil {
		return setup.State.Status, err
	}

	compiler, err := agentosplan.NewCELCompiler()
	if err != nil {
		return failPlanWorkflowSetup(activityCtx, ctx, &setup, lifecycleSync, err.Error(), err)
	}

	expansionCount := input.ExpansionCount
	iterationCount := input.IterationCount
	runtime := newPlanWorkflowRuntime(activityCtx, ctx, controlCh, signalCh, setup.Spec, input, compiler, dispatchMode)
	runtime.Paused = setup.State.Status.LifecycleState == agentos.PlanLifecycleBlocked

	for {
		iterationCount++
		result, err := runPlanWorkflowIteration(&runtime, input, setup.Spec, &setup.State, &validation, &expansionCount, iterationCount)

		// Sync on every lifecycle transition so a blocked/failed plan is
		// immediately queryable; change-detection avoids per-iteration no-op
		// upserts bloating history.
		lifecycleSync.sync(ctx, setup.State.Status.LifecycleState)

		if err != nil {
			drainNexusNodeRunsOnExit(&runtime, err)

			return setup.State.Status, err
		}

		if result.Done {
			drainNexusNodeRuns(&runtime)

			return setup.State.Status, nil
		}
	}
}

// failPlanWorkflowSetup records a setup failure (plan validation or CEL
// compiler) as the terminal plan.failed event, syncs the visible lifecycle so
// the failure is queryable, and returns the combined error.
func failPlanWorkflowSetup(activityCtx, ctx workflow.Context, setup *planWorkflowSetup, lifecycleSync *lifecycleSearchAttributeSync, reason string, cause error) (agentos.RunPlanStatus, error) {
	evt := agentosplan.StateEvent{Kind: agentosplan.EventPlanFailed, Reason: reason}

	applyErr := applyPlanStateEvent(activityCtx, ctx, setup.Spec, &setup.State, &evt)

	lifecycleSync.sync(ctx, setup.State.Status.LifecycleState)

	return setup.State.Status, errors.Join(cause, applyErr)
}

type planWorkflowSetup struct {
	Spec  *agentos.RunPlanSpec
	State agentosplan.State
}

func newPlanWorkflowSetup(ctx workflow.Context, input *planWorkflowInput) (planWorkflowSetup, error) {
	if input == nil {
		return planWorkflowSetup{}, temporal.NewNonRetryableApplicationError("PlanWorkflow input is required", "validation", nil)
	}

	if input.TaskQueues.PlanActivity == "" {
		return planWorkflowSetup{}, temporal.NewNonRetryableApplicationError("PlanWorkflow plan activity task queue is required", "validation", nil)
	}

	if err := validatePlanWorkflowVersion(input.WorkflowVersion); err != nil {
		return planWorkflowSetup{}, temporal.NewNonRetryableApplicationError(err.Error(), "validation", err)
	}

	state, err := initialPlanWorkflowState(input, workflow.Now(ctx))
	if err != nil {
		return planWorkflowSetup{}, err
	}

	return planWorkflowSetup{
		Spec:  &input.Spec,
		State: state,
	}, nil
}

func newPlanWorkflowActivityContext(ctx workflow.Context, taskQueue string) workflow.Context {
	activityCtx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: defaultActivityTimeout,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: defaultActivityMaxAttempts,
		},
	})

	return workflow.WithTaskQueue(activityCtx, taskQueue)
}

type planNodeDispatchMode uint8

const (
	planNodeDispatchActivity planNodeDispatchMode = iota
	planNodeDispatchNexus
)

func planWorkflowDispatchMode(ctx workflow.Context) planNodeDispatchMode {
	if workflow.GetVersion(ctx, planNexusNodeRunsVersionMarker, workflow.DefaultVersion, 1) == 1 {
		return planNodeDispatchNexus
	}

	return planNodeDispatchActivity
}

type planWorkflowRuntime struct {
	ActivityCtx       workflow.Context
	WorkflowCtx       workflow.Context
	ControlCh         workflow.ReceiveChannel
	SignalCh          workflow.ReceiveChannel
	Scheduler         agentosplan.Scheduler
	MaxParallel       int
	Paused            bool
	ProcessedControls map[string]bool
	ProcessedSignals  map[string]bool
	// NexusPeers resolves a node's peer to the endpoint that reaches that town.
	NexusPeers map[string]string
	// NexusEndpoint names the deployment's Nexus endpoint; callers reference it
	// to reach the AgentOS run service.
	NexusEndpoint string
	// NexusNodeRuns reports whether this execution starts nodes through the
	// Nexus run operation (gated by the planNexusNodeRunsVersionMarker).
	NexusNodeRuns bool
	// NodeRuns tracks in-flight Nexus run promises for this execution. It is
	// workflow-local: promises created before a continue-as-new do not survive
	// it, and nodes without a promise fall back to status polling.
	NodeRuns *planNodeRunRegistry
}

type planWorkflowIterationResult struct {
	Done       bool
	Progressed bool
}

type planWorkflowPreScheduleResult struct {
	Done         bool
	SkipSchedule bool
}

func newPlanWorkflowRuntime(activityCtx, workflowCtx workflow.Context, controlCh, signalCh workflow.ReceiveChannel, spec *agentos.RunPlanSpec, input *planWorkflowInput, compiler agentosplan.ExpressionCompiler, dispatchMode planNodeDispatchMode) planWorkflowRuntime {
	nexusNodeRuns := dispatchMode == planNodeDispatchNexus

	maxParallel := normalizePlanParallelism(spec.Policy.MaxParallelNodes)
	if nexusNodeRuns {
		maxParallel = nexusPlanParallelism(spec.Policy.MaxParallelNodes)
	}

	return planWorkflowRuntime{
		ActivityCtx:       activityCtx,
		WorkflowCtx:       workflowCtx,
		ControlCh:         controlCh,
		SignalCh:          signalCh,
		Scheduler:         agentosplan.Scheduler{Expressions: compiler},
		MaxParallel:       maxParallel,
		ProcessedControls: processedPlanWorkflowKeys(input.ProcessedControls),
		ProcessedSignals:  processedPlanWorkflowKeys(input.ProcessedSignals),
		NexusEndpoint:     input.NexusEndpoint,
		NexusPeers:        input.NexusPeers,
		NexusNodeRuns:     nexusNodeRuns,
		NodeRuns:          newPlanNodeRunRegistry(),
	}
}

func runPlanWorkflowIteration(
	runtime *planWorkflowRuntime,
	input *planWorkflowInput,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	iterationCount int32,
) (planWorkflowIterationResult, error) {
	var result planWorkflowIterationResult

	if err := applyPlanIterationGuard(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, iterationCount); err != nil {
		return result, err
	}

	// Nexus-backed nodes complete asynchronously. Settle any resolved promise
	// before controls and signals are validated against node state, and let
	// the bounded wait double as this iteration's poll interval: signals see
	// state at least as fresh as the legacy status-poll path provided.
	settled, paced, err := settleNexusNodePromises(runtime, spec, state, validation, expansionCount)
	if err != nil {
		return result, err
	}

	if done, err := applyPlanWorkflowControls(runtime, spec, state, validation, &result); done {
		return result, err
	}

	signalProgressed, err := applyPlanWorkflowSignals(runtime, spec, state, validation, &result)
	if workflowIterationDone(&result, err) {
		return result, err
	}

	result.Progressed = signalProgressed || settled

	if stop, err := applyPlanWorkflowPreSchedule(runtime, input, spec, state, validation, expansionCount, iterationCount, &result); stop {
		return result, err
	}

	err = applyPlanWorkflowSchedule(runtime, spec, state, validation, expansionCount, &result)
	if workflowIterationDone(&result, err) {
		return result, err
	}

	// When the settle wait paced this iteration, skip the trailing sleep:
	// the poll interval was already consumed by the bounded promise wait,
	// while still honoring Continue-As-New guards.
	if paced {
		if err := continuePlanWorkflowIfNeeded(runtime, input, spec, state, *expansionCount, iterationCount); err != nil {
			return result, err
		}

		return result, nil
	}

	return finishPlanWorkflowIteration(runtime, input, spec, state, expansionCount, iterationCount, &result)
}

func workflowIterationDone(result *planWorkflowIterationResult, err error) bool {
	return err != nil || result.Done
}

func applyPlanWorkflowControls(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	result *planWorkflowIterationResult,
) (bool, error) {
	canceled, err := drainPlanControl(runtime, spec, state, validation.ControlsByNode)
	if err != nil {
		return true, failPlanWorkflowIteration(runtime, spec, state, err)
	}

	result.Done = canceled

	return canceled, nil
}

func applyPlanWorkflowSignals(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	result *planWorkflowIterationResult,
) (bool, error) {
	rejected, signalProgressed, err := drainPlanSignals(runtime, spec, state, validation.Plan.NodeByID, validation.ControlsByNode)
	if err != nil {
		return false, failPlanWorkflowIteration(runtime, spec, state, err)
	}

	result.Done = rejected

	return signalProgressed, nil
}

func applyPlanWorkflowPreSchedule(
	runtime *planWorkflowRuntime,
	input *planWorkflowInput,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	iterationCount int32,
	result *planWorkflowIterationResult,
) (bool, error) {
	guard, err := applyPlanWorkflowPreScheduleGuards(runtime, input, spec, state, validation, expansionCount, iterationCount)
	result.Done = guard.Done

	return err != nil || guard.Done || guard.SkipSchedule, err
}

func applyPlanWorkflowSchedule(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	result *planWorkflowIterationResult,
) error {
	progressed, done, err := schedulePlanWorkflowNodes(runtime, spec, state, validation, expansionCount)
	result.Progressed = result.Progressed || progressed
	result.Done = done

	return err
}

func failPlanWorkflowIteration(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, cause error) error {
	evt4 := agentosplan.StateEvent{Kind: agentosplan.EventPlanFailed, Reason: cause.Error()}
	persistErr := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt4)

	return errors.Join(cause, persistErr)
}

func applyPlanWorkflowPreScheduleGuards(
	runtime *planWorkflowRuntime,
	input *planWorkflowInput,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	iterationCount int32,
) (planWorkflowPreScheduleResult, error) {
	timedOut, err := applyPlanDeadlineGuard(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, validation.ControlsByNode, planDeadlineGuardParams{
		expired:        agentosplan.PlanTimedOut,
		anchor:         func(s agentos.RunPlanStatus) time.Time { return s.StartedAt },
		idempotencyKey: agentosplan.PlanTimeoutControlIdempotencyKey,
		seconds:        func(p agentos.PlanPolicy) int64 { return p.TimeoutSeconds },
		reason:         agentosplan.PlanTimeoutReason,
		eventKind:      agentosplan.EventPlanFailed,
	})
	if err != nil || timedOut {
		return planWorkflowPreScheduleResult{Done: timedOut}, err
	}

	if planNodesTerminal(&state.Status) {
		return planWorkflowPreScheduleResult{Done: true}, applyTerminalPlanState(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state)
	}

	if !runtime.Paused {
		return planWorkflowPreScheduleResult{}, nil
	}

	if timedOut, err := applyPlanDeadlineGuard(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, validation.ControlsByNode, planDeadlineGuardParams{
		expired:        agentosplan.PlanBlockedTimedOut,
		anchor:         func(s agentos.RunPlanStatus) time.Time { return s.BlockedAt },
		idempotencyKey: agentosplan.PlanBlockedTimeoutControlIdempotencyKey,
		seconds:        func(p agentos.PlanPolicy) int64 { return p.ApprovalTimeoutSeconds },
		reason:         agentosplan.PlanBlockedTimeoutReason,
		eventKind:      agentosplan.EventPlanRejected,
	}); err != nil {
		return planWorkflowPreScheduleResult{}, err
	} else if timedOut {
		return planWorkflowPreScheduleResult{Done: true}, nil
	}

	if err := continuePlanWorkflowIfNeeded(runtime, input, spec, state, *expansionCount, iterationCount); err != nil {
		return planWorkflowPreScheduleResult{}, err
	}

	return planWorkflowPreScheduleResult{SkipSchedule: true}, workflow.Sleep(runtime.WorkflowCtx, planNodePollInterval)
}

func schedulePlanWorkflowNodes(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
) (progressed, done bool, err error) {
	decision, err := runtime.Scheduler.Decide(context.Background(), &validation.Plan, &state.Status, agentosplan.Variables(spec, &state.Status))
	if err != nil {
		return false, false, failPlanWorkflowIteration(runtime, spec, state, err)
	}

	decisionProgressed, err := applyPlanSchedulerDecision(runtime, spec, state, validation, expansionCount, decision)
	if err != nil {
		return decisionProgressed, false, err
	}

	pollProgressed, err := pollRunningPlanNodes(runtime, spec, state, validation, expansionCount)
	if err != nil {
		return decisionProgressed || pollProgressed, false, failPlanWorkflowIteration(runtime, spec, state, err)
	}

	progressed = decisionProgressed || pollProgressed

	budgetExceeded, err := applyPlanBudgetGuard(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, validation.ControlsByNode)
	if err != nil || budgetExceeded {
		return progressed, budgetExceeded, err
	}

	if planNodesTerminal(&state.Status) {
		return progressed, true, applyTerminalPlanState(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state)
	}

	return progressed, false, nil
}

func applyPlanSchedulerDecision(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	decision agentosplan.SchedulerDecision,
) (bool, error) {
	if traces := conditionTracesForDecision(decision); len(traces) > 0 {
		evt5 := agentosplan.StateEvent{Kind: agentosplan.EventConditionsEvaluated, ConditionTraces: traces}
		if err := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt5); err != nil {
			return false, err
		}
	}

	skippedProgressed, err := applySkippedPlanNodes(runtime, spec, state, decision)
	if err != nil {
		return skippedProgressed, err
	}

	startedProgressed, err := startReadyPlanNodes(runtime, spec, state, validation, expansionCount, decision)

	return skippedProgressed || startedProgressed, err
}

func applySkippedPlanNodes(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, decision agentosplan.SchedulerDecision) (bool, error) {
	progressed := false

	for _, skipped := range decision.Skipped {
		if !nodeSchedulable(state, skipped.NodeID) {
			continue
		}

		evt6 := agentosplan.StateEvent{
			Kind:   agentosplan.EventNodeSkipped,
			NodeID: skipped.NodeID,
			Reason: skipped.Reason,
		}
		if err := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt6); err != nil {
			return progressed, err
		}

		progressed = true
	}

	return progressed, nil
}

func startReadyPlanNodes(
	runtime *planWorkflowRuntime,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	validation *ValidatePlanOutput,
	expansionCount *int32,
	decision agentosplan.SchedulerDecision,
) (bool, error) {
	progressed := false
	capacity := runtime.MaxParallel - runningNodeCount(&state.Status)

	for i := range decision.Ready {
		if capacity <= 0 {
			return progressed, nil
		}

		if !nodeSchedulable(state, decision.Ready[i].NodeID) {
			continue
		}

		if err := startPlanNode(runtime, spec, state, validation, expansionCount, &decision.Ready[i], validation.Plan.EdgesByTo[decision.Ready[i].NodeID]); err != nil {
			evt7 := agentosplan.StateEvent{Kind: agentosplan.EventNodeFailed, NodeID: decision.Ready[i].NodeID, Reason: err.Error()}
			if persistErr := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt7); persistErr != nil {
				return progressed, errors.Join(err, persistErr)
			}
		}

		capacity--
		progressed = true

		budgetExceeded, err := applyPlanBudgetGuard(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, validation.ControlsByNode)
		if err != nil || budgetExceeded {
			return progressed, err
		}
	}

	return progressed, nil
}

func finishPlanWorkflowIteration(
	runtime *planWorkflowRuntime,
	input *planWorkflowInput,
	spec *agentos.RunPlanSpec,
	state *agentosplan.State,
	expansionCount *int32,
	iterationCount int32,
	result *planWorkflowIterationResult,
) (planWorkflowIterationResult, error) {
	if !result.Progressed && runningNodeCount(&state.Status) == 0 {
		reason := "plan has pending nodes but no runnable or active nodes"
		evt8 := agentosplan.StateEvent{Kind: agentosplan.EventPlanFailed, Reason: reason}

		if err := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt8); err != nil {
			return *result, err
		}

		return *result, fmt.Errorf("%w: %s", agentoscore.ErrInvalidRunPlan, reason)
	}

	if err := continuePlanWorkflowIfNeeded(runtime, input, spec, state, *expansionCount, iterationCount); err != nil {
		return *result, err
	}

	if result.Progressed {
		return *result, nil
	}

	return *result, workflow.Sleep(runtime.WorkflowCtx, planNodePollInterval)
}

func initialPlanWorkflowState(input *planWorkflowInput, now time.Time) (agentosplan.State, error) {
	if input.Continued {
		return agentosplan.NewStateFromStatus(&input.Spec, &input.Status)
	}

	return agentosplan.NewState(&input.Spec, now), nil
}

func continuePlanWorkflowIfNeeded(runtime *planWorkflowRuntime, input *planWorkflowInput, spec *agentos.RunPlanSpec, state *agentosplan.State, expansionCount, iterationCount int32) error {
	if planTerminal(state.Status.LifecycleState) {
		return nil
	}

	info := workflow.GetInfo(runtime.WorkflowCtx)

	decision := agentosplan.EvaluateContinuationPolicy(spec.Policy, agentosplan.ContinuationSnapshot{
		AppliedTransitions:     state.AppliedTransitions(),
		HistoryEvents:          info.GetCurrentHistoryLength(),
		ContinueAsNewSuggested: info.GetContinueAsNewSuggested(),
	})
	if !decision.ShouldContinue {
		return nil
	}

	// Defer proactive transition-count CAN while a Nexus promise is in flight
	// so promise-based completion settles cleanly at the next safepoint;
	// hard history-length or server byte-size pressure continues immediately.
	if decision.Reason == "continue_as_new_events" && runtime.NexusNodeRuns && runtime.NodeRuns.hasRunningPendingPromise(state) {
		return nil
	}

	nextInput := continuedPlanWorkflowInput(input, spec, state, expansionCount, iterationCount, runtime.ProcessedControls, runtime.ProcessedSignals)

	return workflow.NewContinueAsNewError(runtime.WorkflowCtx, PlanWorkflowName, nextInput)
}

// drainNexusNodeRunsOnExit cancels in-flight Nexus node runs on terminal errors,
// leaving them alive when the workflow is only compacting history via
// Continue-As-New.
func drainNexusNodeRunsOnExit(runtime *planWorkflowRuntime, err error) {
	if workflow.IsContinueAsNewError(err) {
		return
	}

	drainNexusNodeRuns(runtime)
}

func continuedPlanWorkflowInput(input *planWorkflowInput, spec *agentos.RunPlanSpec, state *agentosplan.State, expansionCount, iterationCount int32, processedControls, processedSignals map[string]bool) planWorkflowInput {
	nextInput := *input
	nextInput.Spec = *spec
	nextInput.Status = state.Status
	nextInput.Continued = true
	nextInput.ContinuationCount++
	nextInput.IterationCount = iterationCount
	nextInput.ExpansionCount = expansionCount
	nextInput.ProcessedControls = sortedPlanWorkflowKeys(processedControls)
	nextInput.ProcessedSignals = sortedPlanWorkflowKeys(processedSignals)

	return nextInput
}

func processedPlanWorkflowKeys(keys []string) map[string]bool {
	processed := make(map[string]bool, len(keys))
	for _, key := range keys {
		if key == "" {
			continue
		}

		processed[key] = true
	}

	return processed
}

func sortedPlanWorkflowKeys(processed map[string]bool) []string {
	if len(processed) == 0 {
		return nil
	}

	keys := make([]string, 0, len(processed))
	for key, ok := range processed {
		if key == "" || !ok {
			continue
		}

		keys = append(keys, key)
	}

	sort.Strings(keys)

	return keys
}

func applyPlanIterationGuard(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, iterationCount int32) error {
	decision := agentosplan.EvaluateIterationPolicy(spec.Policy, agentosplan.IterationSnapshot{
		Iterations: iterationCount,
	})
	if !decision.ShouldFail {
		return nil
	}

	reason := fmt.Sprintf("plan exceeded max iterations: %d exceeds max %d", iterationCount, spec.Policy.MaxIterations)
	evt9 := agentosplan.StateEvent{Kind: agentosplan.EventPlanFailed, Reason: reason}
	persistErr := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt9)

	return errors.Join(fmt.Errorf("%w: %s", agentoscore.ErrInvalidRunPlan, reason), persistErr)
}

func applyPlanStateEvent(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, event *agentosplan.StateEvent) error {
	if event.At.IsZero() {
		event.At = workflow.Now(workflowCtx)
	}

	event.PreviousLifecycleState = lifecycleForEvent(&state.Status, event)
	if err := state.Apply(event); err != nil {
		return err
	}

	event.NextLifecycleState = lifecycleForEvent(&state.Status, event)

	planEvent, idempotencyKey, err := agentosplan.PlanEventFromStateEvent(spec, &state.Status, event)
	if err != nil {
		return err
	}

	var persisted PersistPlanStateOutput
	if err := workflow.ExecuteActivity(activityCtx, PersistPlanStateActivityName, persistPlanStateInput{
		Spec:           *spec,
		Status:         state.Status,
		Event:          planEvent,
		IdempotencyKey: idempotencyKey,
	}).Get(activityCtx, &persisted); err != nil {
		return err
	}

	return nil
}

func lifecycleForEvent(status *agentos.RunPlanStatus, event *agentosplan.StateEvent) string {
	if event.NodeID == "" {
		return status.LifecycleState
	}

	for i := range status.Nodes {
		if status.Nodes[i].NodeID == event.NodeID {
			return status.Nodes[i].LifecycleState
		}
	}

	return ""
}

// registerPlanStatusQuery publishes the plan's status query, so an operator can
// read the running state without loading the workflow history.
func registerPlanStatusQuery(ctx workflow.Context, state *agentosplan.State) error {
	return workflow.SetQueryHandler(ctx, PlanStatusQueryName, func() (agentos.RunPlanStatus, error) {
		return state.Status, nil
	})
}
