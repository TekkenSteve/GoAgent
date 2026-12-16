package temporal

import (
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/workflow"
)

func startPlanNode(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeSpec, incomingEdges []agentos.PlanEdgeSpec) error {
	activityCtx, workflowCtx := runtime.ActivityCtx, runtime.WorkflowCtx

	if capability, ok := validation.CapabilitiesByNode[node.NodeID]; ok {
		evt10 := agentosplan.StateEvent{Kind: agentosplan.EventCapabilitySelected, NodeID: node.NodeID, Capability: capability}
		if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt10); err != nil {
			return err
		}
	}

	evt11 := agentosplan.StateEvent{Kind: agentosplan.EventNodeReady, NodeID: node.NodeID}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt11); err != nil {
		return err
	}

	attempt := nextNodeAttempt(state, node.NodeID)

	attemptNode, proceed, err := resolvePlanNodeAttempt(runtime, spec, state, node, incomingEdges, attempt)
	if err != nil || !proceed {
		return err
	}

	if runtime.NexusNodeRuns {
		return startPlanNodeViaNexus(runtime, spec, node, &attemptNode, attempt)
	}

	var started StartPlanNodeOutput
	if err := workflow.ExecuteActivity(activityCtx, StartPlanNodeActivityName, startPlanNodeInput{
		PlanID:    spec.PlanID,
		AccountID: spec.AccountID,
		ProjectID: spec.ProjectID,
		Node:      attemptNode,
		Attempt:   attempt,
	}).Get(activityCtx, &started); err != nil {
		return applyNodeAttemptFailure(activityCtx, workflowCtx, spec, state, node, attemptNode.Run.RunID, fmt.Sprintf("start attempt %d failed: %s", attempt, err))
	}

	if runTerminal(started.Status.LifecycleState) {
		return applyNodeRunTerminal(activityCtx, workflowCtx, spec, state, validation, expansionCount, node, &started.Status)
	}

	return nil
}

// resolvePlanNodeAttempt builds the attempt's run spec, resolves its input,
// and records the input-resolved and started state events. proceed is false
// when the attempt failure was already recorded and the caller must not start
// the run.
func resolvePlanNodeAttempt(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, node *agentos.PlanNodeSpec, incomingEdges []agentos.PlanEdgeSpec, attempt int32) (attemptNode agentos.PlanNodeSpec, proceed bool, err error) {
	activityCtx, workflowCtx := runtime.ActivityCtx, runtime.WorkflowCtx

	attemptNode, err = nodeForAttempt(spec.PlanID, node, attempt)
	if err != nil {
		return agentos.PlanNodeSpec{}, false, err
	}

	var resolved ResolvePlanNodeInputOutput
	if err := workflow.ExecuteActivity(activityCtx, ResolvePlanNodeInputActivityName, resolvePlanNodeInputInput{
		Spec:   *spec,
		Status: state.Status,
		Node:   attemptNode,
		Edges:  incomingEdges,
	}).Get(activityCtx, &resolved); err != nil {
		failureErr := applyNodeAttemptFailure(activityCtx, workflowCtx, spec, state, node, attemptNode.Run.RunID, fmt.Sprintf("resolve input for attempt %d failed: %s", attempt, err))

		return agentos.PlanNodeSpec{}, false, failureErr
	}

	attemptNode.Run.Input = resolved.Input
	evt12 := agentosplan.StateEvent{Kind: agentosplan.EventNodeInputResolved, NodeID: node.NodeID, RunID: attemptNode.Run.RunID, InputTrace: resolved.Trace}

	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt12); err != nil {
		return agentos.PlanNodeSpec{}, false, err
	}

	evt13 := agentosplan.StateEvent{Kind: agentosplan.EventNodeStarted, NodeID: node.NodeID, RunID: attemptNode.Run.RunID, Attempt: attempt}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt13); err != nil {
		return agentos.PlanNodeSpec{}, false, err
	}

	return attemptNode, true, nil
}

// failPlanAtStart records a refused plan on the plan itself and returns the
// error, so the caller propagates it without unpacking a status it discards.
func failPlanAtStart(
	activityCtx workflow.Context,
	ctx workflow.Context,
	setup *planWorkflowSetup,
	lifecycleSync *lifecycleSearchAttributeSync,
	cause error,
) error {
	_, err := failPlanWorkflowSetup(activityCtx, ctx, setup, lifecycleSync, cause.Error(), cause)

	return err
}

// validatePlanAtStart runs everything that can refuse a plan before its first
// node starts: the plan's own validation activity, and the check that every
// node naming a peer has an endpoint to reach it. A mapping mistake found here
// is the difference between a plan that fails fast and one that fails halfway
// through its work.
func validatePlanAtStart(
	activityCtx workflow.Context,
	ctx workflow.Context,
	setup *planWorkflowSetup,
	lifecycleSync *lifecycleSearchAttributeSync,
	peers map[string]string,
) (ValidatePlanOutput, error) {
	var validation ValidatePlanOutput

	if err := workflow.ExecuteActivity(activityCtx, ValidatePlanActivityName, validatePlanInput{Spec: *setup.Spec}).Get(activityCtx, &validation); err != nil {
		return ValidatePlanOutput{}, failPlanAtStart(activityCtx, ctx, setup, lifecycleSync, err)
	}

	if err := validatePlanNodePeers(setup.Spec, peers); err != nil {
		return ValidatePlanOutput{}, failPlanAtStart(activityCtx, ctx, setup, lifecycleSync, err)
	}

	return validation, nil
}

func conditionTracesForDecision(decision agentosplan.SchedulerDecision) []agentosplan.ConditionEvaluationTrace {
	if len(decision.ConditionTraces) == 0 {
		return nil
	}

	nodeIDs := make(map[string]struct{}, len(decision.Ready)+len(decision.Skipped))
	for i := range decision.Ready {
		nodeIDs[decision.Ready[i].NodeID] = struct{}{}
	}

	for i := range decision.Skipped {
		nodeIDs[decision.Skipped[i].NodeID] = struct{}{}
	}

	if len(nodeIDs) == 0 {
		return nil
	}

	traces := make([]agentosplan.ConditionEvaluationTrace, 0, len(decision.ConditionTraces))
	for i := range decision.ConditionTraces {
		if _, ok := nodeIDs[decision.ConditionTraces[i].NodeID]; ok {
			traces = append(traces, decision.ConditionTraces[i])
		}
	}

	return traces
}

func pollRunningPlanNodes(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32) (bool, error) {
	progressed := false
	now := workflow.Now(runtime.WorkflowCtx)

	for i := range state.Status.Nodes {
		node := &state.Status.Nodes[i]
		if node.LifecycleState != agentos.PlanNodeRunning {
			continue
		}

		nodeProgressed, err := pollRunningPlanNode(runtime, spec, state, validation, expansionCount, now, node)
		if err != nil {
			return progressed || nodeProgressed, err
		}

		progressed = progressed || nodeProgressed
	}

	return progressed, nil
}

func pollRunningPlanNode(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, now time.Time, node *agentos.PlanNodeStatus) (bool, error) {
	nodeSpec, ok := validation.Plan.NodeByID[node.NodeID]
	if !ok {
		return false, fmt.Errorf("%w: unknown node %q", agentoscore.ErrInvalidRunPlan, node.NodeID)
	}

	if nodeTimedOut(now, node, &nodeSpec) {
		return handleTimedOutPlanNode(runtime, spec, state, node, &nodeSpec)
	}

	if node.RunID == "" {
		return markRunningPlanNodeSucceeded(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, node)
	}

	return refreshRunningPlanNode(runtime, spec, state, validation, expansionCount, node, &nodeSpec)
}

func handleTimedOutPlanNode(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, node *agentos.PlanNodeStatus, nodeSpec *agentos.PlanNodeSpec) (bool, error) {
	// The plan owns run cancelation and sends it with the node-timeout
	// idempotency key. For Nexus-backed nodes the operation is canceled too so
	// the handler stops promptly instead of polling an abandoned run.
	if err := cancelTimedOutNode(runtime.ActivityCtx, spec, node); err != nil {
		return false, err
	}

	runtime.NodeRuns.cancelRun(node.RunID)

	reason := fmt.Sprintf("node timed out after %d seconds", nodeSpec.Policy.TimeoutSeconds)
	if err := applyNodeAttemptFailure(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, nodeSpec, node.RunID, reason); err != nil {
		return true, err
	}

	return true, nil
}

func markRunningPlanNodeSucceeded(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, node *agentos.PlanNodeStatus) (bool, error) {
	evt14 := agentosplan.StateEvent{Kind: agentosplan.EventNodeSucceeded, NodeID: node.NodeID}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt14); err != nil {
		return false, err
	}

	return true, nil
}

// planNodeRunRef pairs the plan's tenant with one of its node runs. The plan
// may only reach child runs it started, so its scope travels with every
// node-addressed operation.
func planNodeRunRef(spec *agentos.RunPlanSpec, runID string) agentos.RunRef {
	return agentos.RunRef{RunID: runID, AccountID: spec.AccountID, ProjectID: spec.ProjectID}
}

func refreshRunningPlanNode(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeStatus, nodeSpec *agentos.PlanNodeSpec) (bool, error) {
	if run, ok := runtime.NodeRuns.get(node.RunID); ok {
		return refreshNexusBackedPlanNode(runtime, spec, state, validation, expansionCount, node, nodeSpec, run)
	}

	activityCtx, workflowCtx := runtime.ActivityCtx, runtime.WorkflowCtx

	var current StatusPlanNodeOutput

	nodeRef := planNodeRunRef(spec, node.RunID)

	if err := workflow.ExecuteActivity(activityCtx, StatusPlanNodeActivityName, statusPlanNodeInput{
		RunID:     nodeRef.RunID,
		AccountID: nodeRef.AccountID,
		ProjectID: nodeRef.ProjectID,
	}).Get(activityCtx, &current); err != nil {
		evt15 := agentosplan.StateEvent{Kind: agentosplan.EventNodeFailed, NodeID: node.NodeID, Reason: err.Error()}
		if persistErr := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt15); persistErr != nil {
			return true, persistErr
		}

		return true, nil
	}

	if !runTerminal(current.Status.LifecycleState) {
		return false, nil
	}

	if err := applyNodeRunTerminal(activityCtx, workflowCtx, spec, state, validation, expansionCount, nodeSpec, &current.Status); err != nil {
		return false, err
	}

	return true, nil
}

func applyNodeRunTerminal(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeSpec, status *agentos.RunStatus) error {
	if err := applyRunBudgetUsage(activityCtx, workflowCtx, spec, state, node, status); err != nil {
		return err
	}

	var published PublishPlanArtifactsOutput
	if err := workflow.ExecuteActivity(activityCtx, PublishPlanArtifactsActivityName, publishPlanArtifactsInput{
		Spec:   *spec,
		Node:   *node,
		Status: *status,
	}).Get(activityCtx, &published); err != nil {
		evt16 := agentosplan.StateEvent{Kind: agentosplan.EventNodeFailed, NodeID: node.NodeID, RunID: status.RunID, Reason: err.Error()}

		return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt16)
	}

	artifacts := published.Artifacts
	if len(artifacts) > 0 {
		evt17 := agentosplan.StateEvent{Kind: agentosplan.EventArtifactsPublished, NodeID: node.NodeID, RunID: status.RunID, Artifacts: artifacts}
		if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt17); err != nil {
			return err
		}
	}

	switch status.LifecycleState {
	case COMPLETED, SUCCEEDED:
		if err := validateRequiredArtifacts(node.Outputs, artifacts); err != nil {
			return applyNodeAttemptFailure(activityCtx, workflowCtx, spec, state, node, status.RunID, err.Error())
		}

		if err := applyPlanExpansion(activityCtx, workflowCtx, spec, state, validation, expansionCount, node, status, artifacts); err != nil {
			return err
		}

		evt18 := agentosplan.StateEvent{Kind: agentosplan.EventNodeSucceeded, NodeID: node.NodeID, RunID: status.RunID}

		return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt18)
	case FAILED:
		return applyNodeAttemptFailure(activityCtx, workflowCtx, spec, state, node, status.RunID, status.Reason)
	case CANCELED:
		evt19 := agentosplan.StateEvent{Kind: agentosplan.EventNodeCanceled, NodeID: node.NodeID, RunID: status.RunID, Reason: status.Reason}

		return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt19)
	}

	return nil
}

func applyPlanExpansion(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeSpec, status *agentos.RunStatus, artifacts []agentoscore.ArtifactRef) error {
	if !hasPlanDeltaArtifact(artifacts) {
		return nil
	}

	var expanded EvaluatePlanExpansionOutput
	if err := workflow.ExecuteActivity(activityCtx, EvaluatePlanExpansionActivityName, evaluatePlanExpansionInput{
		Spec:           *spec,
		Status:         state.Status,
		Node:           *node,
		RunStatus:      *status,
		Artifacts:      artifacts,
		ExpansionCount: *expansionCount,
	}).Get(activityCtx, &expanded); err != nil {
		return err
	}

	if !expanded.Expanded {
		return nil
	}

	nextSpec := expanded.Spec
	evt20 := agentosplan.StateEvent{Kind: agentosplan.EventPlanExpanded, Expansion: expanded.Delta}

	if err := applyPlanStateEvent(activityCtx, workflowCtx, &nextSpec, state, &evt20); err != nil {
		return err
	}

	*spec = nextSpec
	validation.Plan = expanded.Plan
	validation.ControlsByNode = expanded.ControlsByNode
	validation.CapabilitiesByNode = expanded.CapabilitiesByNode
	(*expansionCount)++

	return nil
}

func hasPlanDeltaArtifact(artifacts []agentoscore.ArtifactRef) bool {
	for i := range artifacts {
		if artifacts[i].Kind == agentoscore.ArtifactKindPlanDelta {
			return true
		}
	}

	return false
}

func applyRunBudgetUsage(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, node *agentos.PlanNodeSpec, status *agentos.RunStatus) error {
	if status.BudgetUsage.SpentTokens == 0 && status.BudgetUsage.SpentCents == 0 {
		return nil
	}

	if status.BudgetUsage.SpentTokens < 0 || status.BudgetUsage.SpentCents < 0 {
		return fmt.Errorf("%w: run %q reported negative budget usage", agentoscore.ErrInvalidRunPlan, status.RunID)
	}

	evt21 := agentosplan.StateEvent{
		Kind:        agentosplan.EventBudgetReported,
		NodeID:      node.NodeID,
		RunID:       status.RunID,
		BudgetDelta: status.BudgetUsage,
	}

	return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt21)
}

func applyNodeAttemptFailure(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, node *agentos.PlanNodeSpec, runID, reason string) error {
	if reason == "" {
		reason = "node attempt failed"
	}

	current, ok := state.NodeStatus(node.NodeID)
	if !ok {
		return fmt.Errorf("%w: unknown node %q", agentoscore.ErrInvalidRunPlan, node.NodeID)
	}

	failedAttempt := current.Attempts
	if failedAttempt <= 0 {
		failedAttempt = 1
	}

	nextAttempt := failedAttempt + 1
	if failedAttempt < maxNodeAttempts(node.Policy) {
		evt22 := agentosplan.StateEvent{
			Kind:    agentosplan.EventNodeRetryScheduled,
			NodeID:  node.NodeID,
			RunID:   runID,
			Reason:  reason,
			Attempt: nextAttempt,
		}

		return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt22)
	}

	evt23 := agentosplan.StateEvent{
		Kind:   agentosplan.EventNodeFailed,
		NodeID: node.NodeID,
		RunID:  runID,
		Reason: reason,
	}

	return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt23)
}

func cancelTimedOutNode(activityCtx workflow.Context, spec *agentos.RunPlanSpec, node *agentos.PlanNodeStatus) error {
	planID := spec.PlanID

	if node.RunID == "" {
		return fmt.Errorf("%w: timed out node %q has no active run id", agentoscore.ErrInvalidRunPlan, node.NodeID)
	}

	key, err := agentosplan.NodeTimeoutControlIdempotencyKey(planID, node.NodeID, node.RunID)
	if err != nil {
		return err
	}

	control := agentoscore.ControlRequest{
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: key,
	}
	nodeRef := planNodeRunRef(spec, node.RunID)

	if err := workflow.ExecuteActivity(activityCtx, ControlPlanNodeActivityName, controlPlanNodeInput{
		RunID:     nodeRef.RunID,
		AccountID: nodeRef.AccountID,
		ProjectID: nodeRef.ProjectID,
		Control:   control,
	}).Get(activityCtx, nil); err != nil {
		return err
	}

	return nil
}

// cancelActivePlanNodesAndFail cancels every active node run and then fails
// the plan with the given event kind and reason. Shared by the budget, timeout
// and blocked-approval guards, so each guard differs only in its deadline
// predicate, idempotency key and failure kind.
func cancelActivePlanNodesAndFail(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, controlsByNode map[string][]agentoscore.ControlOperation, kind agentosplan.EventKind, idempotencyKey, reason string) error {
	control := agentoscore.ControlRequest{
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: idempotencyKey,
	}
	if err := controlActivePlanNodes(activityCtx, spec, &state.Status, &control, controlsByNode); err != nil {
		return err
	}

	if err := markActivePlanNodesCanceled(activityCtx, workflowCtx, spec, state, reason); err != nil {
		return err
	}

	evt := agentosplan.StateEvent{Kind: kind, Reason: reason}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt); err != nil {
		return err
	}

	return nil
}

func applyPlanBudgetGuard(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, controlsByNode map[string][]agentoscore.ControlOperation) (bool, error) {
	if !agentosplan.BudgetExceeded(spec.Policy, state.Status.BudgetUsage) {
		return false, nil
	}

	key, err := agentosplan.BudgetExceededControlIdempotencyKey(spec.PlanID, spec.Policy, state.Status.BudgetUsage)
	if err != nil {
		return false, err
	}

	reason := agentosplan.BudgetExceededReason(spec.Policy, state.Status.BudgetUsage)
	if err := cancelActivePlanNodesAndFail(activityCtx, workflowCtx, spec, state, controlsByNode, agentosplan.EventPlanFailed, key, reason); err != nil {
		return false, err
	}

	return true, nil
}

// planDeadlineGuardParams supplies what differs between the wall-clock and
// approval-timeout plan guards: which deadline predicate fires, which status
// field anchors it, and which failure event and reason the plan receives.
type planDeadlineGuardParams struct {
	expired        func(agentos.PlanPolicy, time.Time, time.Time) bool
	anchor         func(agentos.RunPlanStatus) time.Time
	idempotencyKey func(string, time.Time, int64) (string, error)
	seconds        func(agentos.PlanPolicy) int64
	reason         func(agentos.PlanPolicy) string
	eventKind      agentosplan.EventKind
}

// applyPlanDeadlineGuard trips the plan failure pipeline when a plan-level
// deadline passes: cancel active nodes, then fail the plan under a stable
// idempotency key so replays and retries never emit duplicate controls.
func applyPlanDeadlineGuard(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, controlsByNode map[string][]agentoscore.ControlOperation, params planDeadlineGuardParams) (bool, error) {
	anchor := params.anchor(state.Status)
	if !params.expired(spec.Policy, anchor, workflow.Now(workflowCtx)) {
		return false, nil
	}

	key, err := params.idempotencyKey(spec.PlanID, anchor, params.seconds(spec.Policy))
	if err != nil {
		return false, err
	}

	reason := params.reason(spec.Policy)
	if err := cancelActivePlanNodesAndFail(activityCtx, workflowCtx, spec, state, controlsByNode, params.eventKind, key, reason); err != nil {
		return false, err
	}

	return true, nil
}

func nodeTimedOut(now time.Time, status *agentos.PlanNodeStatus, node *agentos.PlanNodeSpec) bool {
	if status.LifecycleState != agentos.PlanNodeRunning || status.StartedAt.IsZero() || node.Policy.TimeoutSeconds <= 0 {
		return false
	}

	return !now.Before(status.StartedAt.Add(time.Duration(node.Policy.TimeoutSeconds) * time.Second))
}

func nextNodeAttempt(state *agentosplan.State, nodeID string) int32 {
	status, ok := state.NodeStatus(nodeID)
	if !ok {
		return 1
	}

	return status.Attempts + 1
}

func nodeForAttempt(planID string, node *agentos.PlanNodeSpec, attempt int32) (agentos.PlanNodeSpec, error) {
	if attempt <= 0 {
		return agentos.PlanNodeSpec{}, fmt.Errorf("%w: node start attempt must be positive", agentoscore.ErrInvalidRunPlan)
	}

	node.Run.RunID = nodeRunIDForAttempt(node.Run.RunID, attempt)

	key, err := agentosplan.NodeStartIdempotencyKey(planID, node.NodeID, attempt)
	if err != nil {
		return agentos.PlanNodeSpec{}, err
	}

	node.Run.IdempotencyKey = key

	return *node, nil
}

func nodeRunIDForAttempt(baseRunID string, attempt int32) string {
	if attempt <= 1 {
		return baseRunID
	}

	return fmt.Sprintf("%s-attempt-%d", baseRunID, attempt)
}

func maxNodeAttempts(policy agentos.NodePolicy) int32 {
	if policy.MaxAttempts <= 0 {
		return 1
	}

	return policy.MaxAttempts
}
