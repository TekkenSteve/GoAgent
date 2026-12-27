package temporal

import (
	"fmt"
	"slices"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/workflow"
)

type planControlDrainResult struct {
	Canceled bool
	Paused   bool
}

func drainPlanControl(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, ch workflow.ReceiveChannel, state *agentosplan.State, paused bool, controlsByNode map[string][]agentoscore.ControlOperation, processed map[string]bool) (canceled, pausedOut bool, err error) {
	var control agentoscore.ControlRequest
	for ch.ReceiveAsync(&control) {
		if err := agentoscore.ValidateControlRequest(&control); err != nil {
			return false, paused, err
		}

		if control.IdempotencyKey == "" {
			return false, paused, fmt.Errorf("%w: control idempotency key is required", agentoscore.ErrInvalidControlOperation)
		}

		if processed[control.IdempotencyKey] {
			continue
		}

		processed[control.IdempotencyKey] = true

		result, err := applyPlanControl(activityCtx, workflowCtx, spec, state, paused, &control, controlsByNode)
		if err != nil {
			return false, result.Paused, err
		}

		paused = result.Paused
		if result.Canceled {
			return true, paused, nil
		}
	}

	return false, paused, nil
}

func applyPlanControl(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, paused bool, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation) (planControlDrainResult, error) {
	result := planControlDrainResult{Paused: paused}

	switch control.Operation {
	case agentoscore.ControlCancel:
		return cancelPlanFromControl(activityCtx, workflowCtx, spec, state, control, controlsByNode, result)
	case agentoscore.ControlPause:
		return pausePlanFromControl(activityCtx, workflowCtx, spec, state, control, controlsByNode, result)
	case agentoscore.ControlResume:
		return resumePlanFromControl(activityCtx, workflowCtx, spec, state, control, controlsByNode, result)
	default:
		return result, nil
	}
}

func cancelPlanFromControl(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation, result planControlDrainResult) (planControlDrainResult, error) {
	if err := controlActivePlanNodes(activityCtx, spec, &state.Status, control, controlsByNode); err != nil {
		return result, err
	}

	if err := markActivePlanNodesCanceled(activityCtx, workflowCtx, spec, state, "cancel requested"); err != nil {
		return result, err
	}

	evt26 := agentosplan.StateEvent{Kind: agentosplan.EventPlanCanceled, Reason: "cancel requested"}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt26); err != nil {
		return result, err
	}

	result.Canceled = true

	return result, nil
}

func pausePlanFromControl(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation, result planControlDrainResult) (planControlDrainResult, error) {
	if err := controlActivePlanNodes(activityCtx, spec, &state.Status, control, controlsByNode); err != nil {
		return blockPlanAfterControlFailure(activityCtx, workflowCtx, spec, state, err)
	}

	gate, err := agentosplan.NewPlanApprovalGate(spec, &state.Status, "pause requested", workflow.Now(workflowCtx))
	if err != nil {
		return result, err
	}

	evt27 := agentosplan.StateEvent{
		Kind:     agentosplan.EventPlanBlocked,
		Reason:   "pause requested",
		Approval: &agentosplan.StateEventApproval{Gate: gate},
	}

	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt27); err != nil {
		return result, err
	}

	result.Paused = true

	return result, nil
}

func resumePlanFromControl(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation, result planControlDrainResult) (planControlDrainResult, error) {
	if err := controlActivePlanNodes(activityCtx, spec, &state.Status, control, controlsByNode); err != nil {
		return blockPlanAfterControlFailure(activityCtx, workflowCtx, spec, state, err)
	}

	evt28 := agentosplan.StateEvent{Kind: agentosplan.EventPlanStarted}
	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt28); err != nil {
		return result, err
	}

	result.Paused = false

	return result, nil
}

func blockPlanAfterControlFailure(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, controlErr error) (planControlDrainResult, error) {
	result := planControlDrainResult{Paused: true}

	gate, err := agentosplan.NewPlanApprovalGate(spec, &state.Status, controlErr.Error(), workflow.Now(workflowCtx))
	if err != nil {
		return result, err
	}

	evt29 := agentosplan.StateEvent{
		Kind:     agentosplan.EventPlanBlocked,
		Reason:   controlErr.Error(),
		Approval: &agentosplan.StateEventApproval{Gate: gate},
	}

	if persistErr := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt29); persistErr != nil {
		return result, persistErr
	}

	return result, nil
}

func markActivePlanNodesCanceled(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, reason string) error {
	if reason == "" {
		reason = "cancel requested"
	}

	running := make([]agentos.PlanNodeStatus, 0, len(state.Status.Nodes))
	for i := range state.Status.Nodes {
		if state.Status.Nodes[i].LifecycleState == agentos.PlanNodeRunning {
			running = append(running, state.Status.Nodes[i])
		}
	}

	for i := range running {
		evt30 := agentosplan.StateEvent{
			Kind:   agentosplan.EventNodeCanceled,
			NodeID: running[i].NodeID,
			RunID:  running[i].RunID,
			Reason: reason,
		}
		if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt30); err != nil {
			return err
		}
	}

	return nil
}

func controlActivePlanNodes(activityCtx workflow.Context, spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation) error {
	inputs, err := activePlanNodeControlInputs(spec, status, control, controlsByNode)
	if err != nil {
		return err
	}

	for i := range inputs {
		if err := workflow.ExecuteActivity(activityCtx, ControlPlanNodeActivityName, inputs[i]).Get(activityCtx, nil); err != nil {
			return err
		}
	}

	return nil
}

func activePlanNodeControlInputs(spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus, control *agentoscore.ControlRequest, controlsByNode map[string][]agentoscore.ControlOperation) ([]controlPlanNodeInput, error) {
	planID := spec.PlanID

	inputs := make([]controlPlanNodeInput, 0, len(status.Nodes))

	for i := range status.Nodes {
		node := &status.Nodes[i]
		if node.LifecycleState != agentos.PlanNodeRunning || node.RunID == "" {
			continue
		}

		if control.Operation != agentoscore.ControlCancel && !nodeSupportsControl(controlsByNode, node.NodeID, control.Operation) {
			return nil, fmt.Errorf("%w: node %q does not declare support for %s", agentoscore.ErrInvalidControlOperation, node.NodeID, control.Operation)
		}

		childControl := *control

		key, err := agentosplan.NodeControlIdempotencyKey(planID, node.NodeID, control.Operation, control.IdempotencyKey)
		if err != nil {
			return nil, err
		}

		childControl.IdempotencyKey = key
		nodeRef := planNodeRunRef(spec, node.RunID)

		inputs = append(inputs, controlPlanNodeInput{
			RunID:     nodeRef.RunID,
			AccountID: nodeRef.AccountID,
			ProjectID: nodeRef.ProjectID,
			Control:   childControl,
		})
	}

	return inputs, nil
}

func nodeSupportsControl(controlsByNode map[string][]agentoscore.ControlOperation, nodeID string, op agentoscore.ControlOperation) bool {
	return slices.Contains(controlsByNode[nodeID], op)
}

type planSignalDrainResult struct {
	Rejected   bool
	Paused     bool
	Progressed bool
}

func drainPlanSignals(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, ch workflow.ReceiveChannel, state *agentosplan.State, paused bool, nodes map[string]agentos.PlanNodeSpec, controlsByNode map[string][]agentoscore.ControlOperation, processed map[string]bool) (rejected, pausedOut, progressedOut bool, err error) {
	var signal agentoscore.Signal

	progressed := false

	for ch.ReceiveAsync(&signal) {
		if err := agentosplan.ValidatePlanSignal(&signal); err != nil {
			return false, paused, progressed, err
		}

		if processed[signal.IdempotencyKey] {
			continue
		}

		processed[signal.IdempotencyKey] = true

		result, err := applyPlanSignal(activityCtx, workflowCtx, spec, state, paused, nodes, controlsByNode, &signal)
		if err != nil {
			return false, result.Paused, progressed || result.Progressed, err
		}

		paused = result.Paused
		progressed = progressed || result.Progressed

		if result.Rejected {
			return true, paused, progressed, nil
		}
	}

	return false, paused, progressed, nil
}

func applyPlanSignal(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, paused bool, nodes map[string]agentos.PlanNodeSpec, controlsByNode map[string][]agentoscore.ControlOperation, signal *agentoscore.Signal) (planSignalDrainResult, error) {
	result := planSignalDrainResult{Paused: paused}

	switch signal.Type {
	case agentoscore.SignalPlanNodeRetry:
		return retryPlanNodeFromSignal(activityCtx, workflowCtx, spec, state, nodes, signal, result)
	case agentoscore.SignalPlanApprove:
		return approvePlanFromSignal(activityCtx, workflowCtx, spec, state, signal, result)
	case agentoscore.SignalPlanReject:
		return rejectPlanFromSignal(activityCtx, workflowCtx, spec, state, controlsByNode, signal, result)
	case agentoscore.SignalControlPause, agentoscore.SignalControlResume, agentoscore.SignalControlCancel:
		return result, nil
	// Signals addressed to whatever is running inside a node are forwarded to
	// it: the node's run may be a native step queue, which is what a queue
	// modification or an outside event is for.
	case agentoscore.SignalUserMessage, agentoscore.SignalUserApproval, agentoscore.SignalUserReject,
		agentoscore.SignalToolResult, agentoscore.SignalHumanFeedback, agentoscore.SignalConfigPatch,
		agentoscore.SignalStepModify, agentoscore.SignalExternalEvent,
		agentoscore.SignalMemoryPatch:
		if err := signalActivePlanNodes(activityCtx, spec, state, signal); err != nil {
			return result, err
		}

		return result, nil
	default:
		return result, nil
	}
}

func signalActivePlanNodes(activityCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, signal *agentoscore.Signal) error {
	for i := range state.Status.Nodes {
		node := &state.Status.Nodes[i]
		if node.LifecycleState != agentos.PlanNodeRunning || node.RunID == "" {
			continue
		}

		nodeRef := planNodeRunRef(spec, node.RunID)

		if err := workflow.ExecuteActivity(activityCtx, SignalPlanNodeActivityName, signalPlanNodeInput{
			RunID:     nodeRef.RunID,
			AccountID: nodeRef.AccountID,
			ProjectID: nodeRef.ProjectID,
			Signal:    *signal,
		}).Get(activityCtx, nil); err != nil {
			return err
		}
	}

	return nil
}

func retryPlanNodeFromSignal(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, nodes map[string]agentos.PlanNodeSpec, signal *agentoscore.Signal, result planSignalDrainResult) (planSignalDrainResult, error) {
	if err := applyManualNodeRetry(activityCtx, workflowCtx, spec, state, nodes, signal); err != nil {
		return result, err
	}

	result.Paused = false
	result.Progressed = true

	return result, nil
}

func approvePlanFromSignal(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, signal *agentoscore.Signal, result planSignalDrainResult) (planSignalDrainResult, error) {
	if state.Status.LifecycleState != agentos.PlanLifecycleBlocked {
		return result, fmt.Errorf("%w: approve requires blocked plan state", agentoscore.ErrInvalidSignal)
	}

	decision, err := agentosplan.PlanApprovalDecisionFromSignal(spec, &state.Status, signal, true, workflow.Now(workflowCtx))
	if err != nil {
		return result, err
	}

	approval, err := approvalEventForSignal(spec, &state.Status, decision.Reason, workflow.Now(workflowCtx), &decision)
	if err != nil {
		return result, err
	}

	evt31 := agentosplan.StateEvent{
		Kind:     agentosplan.EventPlanApproved,
		Reason:   decision.Reason,
		Approval: approval,
	}

	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt31); err != nil {
		return result, err
	}

	result.Paused = false
	result.Progressed = true

	return result, nil
}

func rejectPlanFromSignal(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, controlsByNode map[string][]agentoscore.ControlOperation, signal *agentoscore.Signal, result planSignalDrainResult) (planSignalDrainResult, error) {
	decision, err := agentosplan.PlanApprovalDecisionFromSignal(spec, &state.Status, signal, false, workflow.Now(workflowCtx))
	if err != nil {
		return result, err
	}

	reason := decision.Reason
	if reason == "" {
		reason = "plan rejected"
	}

	key, err := agentosplan.PlanSignalCancelControlIdempotencyKey(spec.PlanID, signal)
	if err != nil {
		return result, err
	}

	control := agentoscore.ControlRequest{
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: key,
	}
	if err := controlActivePlanNodes(activityCtx, spec, &state.Status, &control, controlsByNode); err != nil {
		return result, err
	}

	if err := markActivePlanNodesCanceled(activityCtx, workflowCtx, spec, state, reason); err != nil {
		return result, err
	}

	approval, err := approvalEventForSignal(spec, &state.Status, reason, workflow.Now(workflowCtx), &decision)
	if err != nil {
		return result, err
	}

	evt32 := agentosplan.StateEvent{
		Kind:     agentosplan.EventPlanRejected,
		Reason:   reason,
		Approval: approval,
	}

	if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt32); err != nil {
		return result, err
	}

	result.Rejected = true
	result.Progressed = true

	return result, nil
}

// approvalEventForSignal builds the StateEvent approval payload for an
// approve/reject decision. A blocked plan persisted before the
// auditable-approval feature has no gate snapshot; a fresh gate is derived from
// the live topology so the decision is still auditable. A reject of a
// never-blocked plan records no gate (the decision stays in the durable event
// ledger, where it belongs, without implying a gate existed).
func approvalEventForSignal(spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus, reason string, now time.Time, decision *agentos.PlanApprovalDecision) (*agentosplan.StateEventApproval, error) {
	approval := &agentosplan.StateEventApproval{Decision: decision}

	if status.Approval == nil && status.LifecycleState == agentos.PlanLifecycleBlocked {
		gate, err := agentosplan.NewPlanApprovalGate(spec, status, reason, now)
		if err != nil {
			return nil, err
		}

		approval.Gate = gate
	}

	return approval, nil
}

func applyManualNodeRetry(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State, nodes map[string]agentos.PlanNodeSpec, signal *agentoscore.Signal) error {
	// A retry signal for a node whose automatic retry is already scheduled
	// (ready after a failed attempt) is satisfied by that pending retry.
	// Acknowledge it instead of failing the plan over an operator/UI race —
	// with asynchronous run completion the signal routinely lands between
	// the attempt failure and the scheduled retry's start.
	if manualRetryAlreadyScheduled(signal, state) {
		return nil
	}

	retry, err := manualNodeRetry(signal, state, nodes)
	if err != nil {
		return err
	}

	if state.Status.LifecycleState == agentos.PlanLifecycleBlocked || state.Status.LifecycleState == agentos.PlanLifecycleFailed {
		evt33 := agentosplan.StateEvent{Kind: agentosplan.EventPlanApproved, Reason: retry.reason}
		if err := applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt33); err != nil {
			return err
		}
	}

	evt34 := agentosplan.StateEvent{
		Kind:    agentosplan.EventNodeRetryScheduled,
		NodeID:  retry.node.NodeID,
		RunID:   retry.current.RunID,
		Reason:  retry.reason,
		Attempt: retry.nextAttempt,
	}

	return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt34)
}

type manualRetryRequest struct {
	node        agentos.PlanNodeSpec
	current     agentos.PlanNodeStatus
	reason      string
	nextAttempt int32
}

// manualRetryAlreadyScheduled reports whether the retry signal targets a node
// whose retry is already scheduled: ready after at least one failed attempt.
func manualRetryAlreadyScheduled(signal *agentoscore.Signal, state *agentosplan.State) bool {
	nodeID, err := agentosplan.PlanSignalNodeID(signal)
	if err != nil {
		return false
	}

	current, ok := state.NodeStatus(nodeID)

	return ok && current.LifecycleState == agentos.PlanNodeReady && current.Attempts > 0
}

func manualNodeRetry(signal *agentoscore.Signal, state *agentosplan.State, nodes map[string]agentos.PlanNodeSpec) (manualRetryRequest, error) {
	nodeID, err := agentosplan.PlanSignalNodeID(signal)
	if err != nil {
		return manualRetryRequest{}, err
	}

	nodeSpec, ok := nodes[nodeID]
	if !ok {
		return manualRetryRequest{}, fmt.Errorf("%w: unknown node %q", agentoscore.ErrInvalidRunPlan, nodeID)
	}

	current, ok := state.NodeStatus(nodeID)
	if !ok {
		return manualRetryRequest{}, fmt.Errorf("%w: unknown node %q", agentoscore.ErrInvalidRunPlan, nodeID)
	}

	reason := agentosplan.PlanSignalReason(signal)
	if reason == "" {
		reason = "manual retry requested"
	}

	nextAttempt := nextManualRetryAttempt(&current)
	if err := validateManualRetryAttempt(nodeID, nodeSpec.Policy, &current, nextAttempt); err != nil {
		return manualRetryRequest{}, err
	}

	return manualRetryRequest{node: nodeSpec, current: current, reason: reason, nextAttempt: nextAttempt}, nil
}

func nextManualRetryAttempt(current *agentos.PlanNodeStatus) int32 {
	failedAttempts := current.Attempts
	if failedAttempts <= 0 {
		failedAttempts = 1
	}

	return failedAttempts + 1
}

func validateManualRetryAttempt(nodeID string, policy agentos.NodePolicy, current *agentos.PlanNodeStatus, nextAttempt int32) error {
	if current.LifecycleState != agentos.PlanNodeFailed {
		return fmt.Errorf("%w: node %q is %s, not failed", agentoscore.ErrInvalidSignal, nodeID, current.LifecycleState)
	}

	maxAttempts := maxNodeAttempts(policy)
	if nextAttempt > maxAttempts {
		return fmt.Errorf("%w: node %q retry attempt %d exceeds max attempts %d", agentoscore.ErrInvalidSignal, nodeID, nextAttempt, maxAttempts)
	}

	return nil
}

func normalizePlanParallelism(maxParallel int32) int {
	if maxParallel <= 0 {
		return defaultPlanParallelism
	}

	return int(maxParallel)
}

func nexusPlanParallelism(maxParallel int32) int {
	return min(normalizePlanParallelism(maxParallel), maxNexusPlanParallelism)
}

func runningNodeCount(status *agentos.RunPlanStatus) int {
	count := 0

	for i := range status.Nodes {
		if status.Nodes[i].LifecycleState == agentos.PlanNodeRunning {
			count++
		}
	}

	return count
}

func nodeSchedulable(state *agentosplan.State, nodeID string) bool {
	status, ok := state.NodeStatus(nodeID)
	if !ok {
		return false
	}

	return status.LifecycleState == agentos.PlanNodePending || status.LifecycleState == agentos.PlanNodeReady
}

func planNodesTerminal(status *agentos.RunPlanStatus) bool {
	if len(status.Nodes) == 0 {
		return false
	}

	for i := range status.Nodes {
		if !planNodeTerminal(status.Nodes[i].LifecycleState) {
			return false
		}
	}

	return true
}

func planTerminal(lifecycle string) bool {
	switch lifecycle {
	case agentos.PlanLifecycleSucceeded, agentos.PlanLifecycleFailed, agentos.PlanLifecycleCanceled:
		return true
	default:
		return false
	}
}

func planNodeTerminal(lifecycle string) bool {
	switch lifecycle {
	case agentos.PlanNodeSucceeded, agentos.PlanNodeFailed, agentos.PlanNodeSkipped, agentos.PlanNodeCanceled:
		return true
	default:
		return false
	}
}

func runTerminal(lifecycle string) bool {
	switch lifecycle {
	case COMPLETED, SUCCEEDED, FAILED, CANCELED:
		return true
	default:
		return false
	}
}

func applyTerminalPlanState(activityCtx, workflowCtx workflow.Context, spec *agentos.RunPlanSpec, state *agentosplan.State) error {
	for i := range state.Status.Nodes {
		node := &state.Status.Nodes[i]
		switch node.LifecycleState {
		case agentos.PlanNodeFailed:
			reason := node.Reason
			if reason == "" {
				reason = "node failed: " + node.NodeID
			}

			evt35 := agentosplan.StateEvent{Kind: agentosplan.EventPlanFailed, Reason: reason}

			return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt35)
		case agentos.PlanNodeCanceled:
			reason := node.Reason
			if reason == "" {
				reason = "node canceled: " + node.NodeID
			}

			evt36 := agentosplan.StateEvent{Kind: agentosplan.EventPlanCanceled, Reason: reason}

			return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt36)
		}
	}

	evt37 := agentosplan.StateEvent{Kind: agentosplan.EventPlanSucceeded}

	return applyPlanStateEvent(activityCtx, workflowCtx, spec, state, &evt37)
}
