package temporal

import (
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/agentos/nexusapi"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/workflow"
)

// planNodeRunRegistry maps run IDs to their in-flight Nexus operation
// promises.
type planNodeRunRegistry struct {
	runs map[string]*planNodeRun
}

type planNodeRun struct {
	future workflow.NexusOperationFuture
	cancel workflow.CancelFunc
}

func newPlanNodeRunRegistry() *planNodeRunRegistry {
	return &planNodeRunRegistry{runs: map[string]*planNodeRun{}}
}

func (r *planNodeRunRegistry) add(runID string, future workflow.NexusOperationFuture, cancel workflow.CancelFunc) {
	r.runs[runID] = &planNodeRun{future: future, cancel: cancel}
}

func (r *planNodeRunRegistry) get(runID string) (*planNodeRun, bool) {
	run, ok := r.runs[runID]

	return run, ok
}

func (r *planNodeRunRegistry) remove(runID string) {
	delete(r.runs, runID)
}

// cancelRun cancels one node's Nexus operation; the operation workflow then
// best-effort cancels the underlying run. The registry entry is kept so the
// exit drain can wait for the cancelation to actually be delivered — Nexus
// only guarantees delivery while the caller Workflow is still running.
func (r *planNodeRunRegistry) cancelRun(runID string) {
	if run, ok := r.runs[runID]; ok && run.cancel != nil {
		run.cancel()
	}
}

// pendingRunIDs returns the run IDs with unsettled Nexus promises.
func (r *planNodeRunRegistry) pendingRunIDs() []string {
	ids := make([]string, 0, len(r.runs))
	for runID, run := range r.runs {
		if !run.future.IsReady() {
			ids = append(ids, runID)
		}
	}

	return ids
}

func (r *planNodeRunRegistry) len() int {
	return len(r.runs)
}

func (r *planNodeRunRegistry) runIDs() []string {
	ids := make([]string, 0, len(r.runs))
	for runID := range r.runs {
		ids = append(ids, runID)
	}

	return ids
}

// drainResolved removes every promise that has settled, discarding its result.
// It is used on the way out of the Workflow, where results no longer matter
// but pending operations must not block completion.
func (r *planNodeRunRegistry) drainResolved(ctx workflow.Context) {
	for runID, run := range r.runs {
		if !run.future.IsReady() {
			continue
		}

		var out nexusapi.RunOutput
		if err := run.future.Get(ctx, &out); err != nil {
			workflow.GetLogger(ctx).Debug("plan node nexus operation resolved on drain", "run_id", runID, "error", err)
		}

		delete(r.runs, runID)
	}
}

// hasRunningPendingPromise reports whether any node still running in plan state
// has an unresolved Nexus promise.
func (r *planNodeRunRegistry) hasRunningPendingPromise(state *agentosplan.State) bool {
	for i := range state.Status.Nodes {
		node := &state.Status.Nodes[i]
		if node.LifecycleState != agentos.PlanNodeRunning || node.RunID == "" {
			continue
		}

		if run, ok := r.runs[node.RunID]; ok && !run.future.IsReady() {
			return true
		}
	}

	return false
}

// settleNexusNodePromises waits (bounded by one poll interval plus slack) for
// any pending Nexus node promise to resolve, then applies every resolved
// promise to plan state. It returns whether any node progressed and whether
// the wait paced this iteration (pending promises existed, so the trailing
// poll sleep is redundant). For executions without Nexus node runs it is a
// no-op.
func settleNexusNodePromises(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32) (settled, paced bool, err error) {
	if !runtime.NexusNodeRuns || !runtime.NodeRuns.hasRunningPendingPromise(state) {
		return false, false, nil
	}

	if _, err := workflow.AwaitWithTimeout(runtime.WorkflowCtx, planNodePollInterval+planNodePromiseWaitSlack, func() bool {
		return !runtime.NodeRuns.hasRunningPendingPromise(state)
	}); err != nil {
		return false, true, err
	}

	progressed, err := applySettledNexusNodePromises(runtime, spec, state, validation, expansionCount)

	return progressed, true, err
}

// drainNexusNodeRuns cancels every operation this execution still has pending
// and waits, bounded, for those cancelations to be delivered before the
// Workflow returns. Nexus does not attempt cancelation once the caller
// Workflow has completed, so skipping this would leave backend runs orphaned.
func drainNexusNodeRuns(runtime *planWorkflowRuntime) {
	if !runtime.NexusNodeRuns || runtime.NodeRuns.len() == 0 {
		return
	}

	for _, runID := range runtime.NodeRuns.runIDs() {
		runtime.NodeRuns.cancelRun(runID)
	}

	if _, err := workflow.AwaitWithTimeout(runtime.WorkflowCtx, planNodeNexusDrainTimeout, func() bool {
		return len(runtime.NodeRuns.pendingRunIDs()) == 0
	}); err != nil {
		workflow.GetLogger(runtime.WorkflowCtx).Warn("plan nexus node runs - drain wait interrupted", "error", err)
	}

	runtime.NodeRuns.drainResolved(runtime.WorkflowCtx)
}

// applySettledNexusNodePromises applies every resolved promise to plan state.
func applySettledNexusNodePromises(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32) (bool, error) {
	progressed := false

	for i := range state.Status.Nodes {
		node := &state.Status.Nodes[i]
		if node.LifecycleState != agentos.PlanNodeRunning || node.RunID == "" {
			continue
		}

		run, ok := runtime.NodeRuns.get(node.RunID)
		if !ok || !run.future.IsReady() {
			continue
		}

		nodeSpec, ok := validation.Plan.NodeByID[node.NodeID]
		if !ok {
			return progressed, fmt.Errorf("%w: unknown node %q", agentoscore.ErrInvalidRunPlan, node.NodeID)
		}

		nodeProgressed, err := applyNexusNodePromise(runtime, spec, state, validation, expansionCount, node, &nodeSpec, run)
		if err != nil {
			return progressed, err
		}

		progressed = progressed || nodeProgressed
	}

	return progressed, nil
}

// validatePlanNodePeers rejects a plan whose node names a peer this deployment
// has no endpoint for, before any node starts. Nodes added later by a plan
// expansion are caught at dispatch instead, because the expansion happens after
// this check.
func validatePlanNodePeers(spec *agentos.RunPlanSpec, peers map[string]string) error {
	for i := range spec.Nodes {
		node := &spec.Nodes[i]

		if _, err := nexusEndpointFor(peers, "", node.Peer); err != nil {
			return fmt.Errorf("%w: node %q: %w", agentoscore.ErrInvalidRunPlan, node.NodeID, err)
		}
	}

	return nil
}

// nexusEndpointFor resolves the endpoint a node's run operation goes to: the
// endpoint of the town the node names, or the deployment's own endpoint when it
// names none. A peer without a mapping is refused rather than silently run
// locally: running a node in the wrong town is worse than not running it.
func nexusEndpointFor(peers map[string]string, localEndpoint, peer string) (string, error) {
	if peer == "" {
		return localEndpoint, nil
	}

	endpoint, ok := peers[peer]
	if !ok {
		return "", fmt.Errorf("%w: peer %q has no Nexus endpoint in this deployment", agentoscore.ErrInvalidRunPlan, peer)
	}

	return endpoint, nil
}

// startPlanNodeViaNexus starts the node run through the AgentOS Nexus run
// operation. The operation's activity routes the start through the plan node
// starter (ownership bookkeeping stays atomic with the start), and the
// returned promise resolves when the run reaches a terminal state — no status
// polling. Start failures surface on the promise, not here.
func startPlanNodeViaNexus(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, node, attemptNode *agentos.PlanNodeSpec, attempt int32) error {
	runSpec := attemptNode.Run
	runSpec.AccountID = spec.AccountID
	runSpec.ProjectID = spec.ProjectID

	if runSpec.IdempotencyKey == "" {
		key, err := agentosplan.NodeStartIdempotencyKey(spec.PlanID, node.NodeID, attempt)
		if err != nil {
			return err
		}

		runSpec.IdempotencyKey = key
	}

	runCtx, cancel := workflow.WithCancel(runtime.WorkflowCtx)

	// All three Nexus timeouts are set deliberately: schedule-to-start fails
	// fast when no handler is polling, start-to-close bounds the run once the
	// handler owns it, and schedule-to-close stays beyond the plan's own node
	// timeout so the plan cancels the operation itself (and Nexus keeps
	// delivering that cancelation) instead of the deadline abandoning it.
	timeout := planNodeNexusDefaultTimeout
	if node.Policy.TimeoutSeconds > 0 {
		timeout = time.Duration(node.Policy.TimeoutSeconds)*time.Second + planNodeNexusCancelGrace
	}

	options := workflow.NexusOperationOptions{
		ScheduleToStartTimeout: nexusRunScheduleToStartTimeout,
		StartToCloseTimeout:    timeout,
		ScheduleToCloseTimeout: timeout + nexusRunScheduleToStartTimeout,
	}

	endpoint, err := nexusEndpointFor(runtime.NexusPeers, runtime.NexusEndpoint, node.Peer)
	if err != nil {
		return err
	}

	future := workflow.NewNexusClient(endpoint, nexusapi.ServiceName).ExecuteOperation(
		runCtx,
		nexusapi.RunOperationName,
		nexusapi.RunRequest{
			RequestID: runSpec.IdempotencyKey,
			Spec:      &runSpec,
			PlanScope: &nexusapi.RunPlanScope{PlanID: spec.PlanID, NodeID: node.NodeID},
		},
		options,
	)
	runtime.NodeRuns.add(runSpec.RunID, future, cancel)

	return nil
}

// refreshNexusBackedPlanNode applies the node's Nexus run promise: a pending
// promise is zero-cost (no backend roundtrip), a resolved one carries the
// terminal run status directly. The promise is dropped after resolution;
// anything non-terminal that still slips through falls back to status polling
// on the next tick.
func refreshNexusBackedPlanNode(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeStatus, nodeSpec *agentos.PlanNodeSpec, run *planNodeRun) (bool, error) {
	if !run.future.IsReady() {
		return false, nil
	}

	return applyNexusNodePromise(runtime, spec, state, validation, expansionCount, node, nodeSpec, run)
}

// applyNexusNodePromise drains one resolved Nexus run promise into plan
// state: an operation failure fails the node, a terminal status flows through
// the standard terminal handling (budget, artifacts, expansion).
func applyNexusNodePromise(runtime *planWorkflowRuntime, spec *agentos.RunPlanSpec, state *agentosplan.State, validation *ValidatePlanOutput, expansionCount *int32, node *agentos.PlanNodeStatus, nodeSpec *agentos.PlanNodeSpec, run *planNodeRun) (bool, error) {
	runtime.NodeRuns.remove(node.RunID)

	var out nexusapi.RunOutput
	if err := run.future.Get(runtime.WorkflowCtx, &out); err != nil {
		evt15 := agentosplan.StateEvent{Kind: agentosplan.EventNodeFailed, NodeID: node.NodeID, RunID: node.RunID, Reason: err.Error()}
		if persistErr := applyPlanStateEvent(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, &evt15); persistErr != nil {
			return true, persistErr
		}

		return true, nil
	}

	if !runTerminal(out.Status.LifecycleState) {
		return false, nil
	}

	if err := applyNodeRunTerminal(runtime.ActivityCtx, runtime.WorkflowCtx, spec, state, validation, expansionCount, nodeSpec, &out.Status); err != nil {
		return false, err
	}

	return true, nil
}
