package temporal

import (
	"context"
	"errors"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/client"
	sdktemporal "go.temporal.io/sdk/temporal"
)

func validateExternalPlanEvent(incoming *agentos.ExternalPlanEvent) error {
	if incoming == nil {
		return fmt.Errorf("%w: external plan event is required", agentoscore.ErrInvalidPlanEvent)
	}

	if err := agentosplan.ValidatePlanRef(incoming.Plan); err != nil {
		return err
	}

	if incoming.NodeID == "" {
		return fmt.Errorf("%w: external plan event node id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.EventID == "" {
		return fmt.Errorf("%w: external plan event id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.EventType == "" {
		return fmt.Errorf("%w: external plan event type is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.RunID == "" {
		return fmt.Errorf("%w: external plan event run id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.Source == "" {
		return fmt.Errorf("%w: external plan event source is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.Timestamp.IsZero() {
		return fmt.Errorf("%w: external plan event timestamp is required", agentoscore.ErrInvalidPlanEvent)
	}

	if incoming.Event.Sequence <= 0 {
		return fmt.Errorf("%w: external plan event sequence must be positive", agentoscore.ErrInvalidPlanEvent)
	}

	return nil
}

func validateExternalPlanNode(spec *agentos.RunPlanSpec, incoming *agentos.ExternalPlanEvent) error {
	for i := range spec.Nodes {
		node := &spec.Nodes[i]
		if node.NodeID != incoming.NodeID {
			continue
		}

		if node.Run.RunID != incoming.Event.RunID {
			return fmt.Errorf("%w: external event run %q does not match node %q run %q", agentoscore.ErrInvalidPlanEvent, incoming.Event.RunID, incoming.NodeID, node.Run.RunID)
		}

		return nil
	}

	return fmt.Errorf("%w: external event node %q is not in plan %q", agentoscore.ErrInvalidPlanEvent, incoming.NodeID, spec.PlanID)
}

func (r *planRuntime) validateControlPlanRequest(ctx context.Context, ref agentos.PlanRef, control *agentoscore.ControlRequest) error {
	if err := agentosplan.ValidatePlanRef(ref); err != nil {
		return err
	}

	if err := agentoscore.ValidateControlRequest(control); err != nil {
		return err
	}

	if control.IdempotencyKey == "" {
		return fmt.Errorf("%w: control idempotency key is required", agentoscore.ErrInvalidControlOperation)
	}

	if control.ActorID == "" {
		return fmt.Errorf("%w: control actor id is required", agentoscore.ErrInvalidControlOperation)
	}

	_, _, err := r.authorizePlan(ctx, ref)

	return err
}

func (r *planRuntime) deliverControlPlanCommand(ctx context.Context, ref agentos.PlanRef, control *agentoscore.ControlRequest, command *agentosplan.PlanCommandRecord) error {
	if r.temporalClient == nil {
		err := errPlanRuntimeTemporalClientNotConfigured
		markErr := r.markPlanCommandFailed(ctx, command, err)

		return errors.Join(err, markErr)
	}

	err := r.temporalClient.SignalWorkflow(ctx, planWorkflowID(ref.PlanID), "", PlanControlSignalName, control)
	if err == nil {
		return nil
	}

	markErr := r.markPlanCommandFailed(ctx, command, err)

	return errors.Join(fmt.Errorf("agentos temporal plan runtime - control plan workflow: %w", err), markErr)
}

func (r *planRuntime) SubscribePlan(ctx context.Context, scope *agentos.PlanStreamScope) (agentoscore.Subscription, error) {
	if r == nil {
		return nil, errPlanRuntimeNotConfigured
	}

	if r.planEvents == nil {
		return nil, errPlanRuntimePlanEventStoreRequired
	}

	if err := agentosplan.ValidatePlanStreamScope(scope); err != nil {
		return nil, err
	}

	if _, _, err := r.authorizePlan(ctx, agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}); err != nil {
		return nil, err
	}

	events, err := r.planEvents.ListPlanEvents(ctx, scope, 0)
	if err != nil {
		return nil, err
	}

	if r.planLiveEvents == nil {
		return newPlanReplaySubscription(events), nil
	}

	liveScope := *scope
	replaySequence := lastPlanEventSequence(scope.AfterSequence, events)
	liveScope.AfterSequence = replaySequence

	live, err := r.planLiveEvents.SubscribePlanEvents(ctx, &liveScope)
	if err != nil {
		return nil, err
	}

	catchUpScope := *scope
	catchUpScope.AfterSequence = replaySequence

	catchUpEvents, err := r.planEvents.ListPlanEvents(ctx, &catchUpScope, 0)
	if err != nil {
		return nil, errors.Join(err, live.Close())
	}

	replayEvents := append(append([]agentos.PlanEvent(nil), events...), catchUpEvents...)
	liveAfterSequence := lastPlanEventSequence(replaySequence, catchUpEvents)

	return newPlanReplayThenLiveSubscriptionAfter(scope, replayEvents, live, liveAfterSequence), nil
}

func (r *planRuntime) ListPlanEvents(ctx context.Context, scope *agentos.PlanEventScope) ([]agentos.PlanEvent, error) {
	if r == nil {
		return nil, errPlanRuntimeNotConfigured
	}

	if r.planEvents == nil {
		return nil, errPlanRuntimePlanEventStoreRequired
	}

	if err := agentosplan.ValidatePlanEventScope(scope); err != nil {
		return nil, err
	}

	if _, _, err := r.authorizePlan(ctx, agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}); err != nil {
		return nil, err
	}

	streamScope := planEventStreamScope(scope)

	return r.planEvents.ListPlanEvents(ctx, &streamScope, scope.Limit)
}

func (r *planRuntime) ListPlanDebugTraces(ctx context.Context, scope *agentos.PlanDebugTraceScope) ([]agentos.PlanDebugTrace, error) {
	if r == nil {
		return nil, errPlanRuntimeNotConfigured
	}

	if r.planEvents == nil {
		return nil, errPlanRuntimePlanEventStoreRequired
	}

	if err := agentosplan.ValidatePlanDebugTraceScope(scope); err != nil {
		return nil, err
	}

	if _, _, err := r.authorizePlan(ctx, agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}); err != nil {
		return nil, err
	}

	streamScope := planDebugTraceStreamScope(scope)

	events, err := r.planEvents.ListPlanEvents(ctx, &streamScope, 0)
	if err != nil {
		return nil, err
	}

	traces, err := agentosplan.BuildPlanDebugTraces(events)
	if err != nil {
		return nil, err
	}

	if scope.Limit > 0 && len(traces) > scope.Limit {
		traces = traces[:scope.Limit]
	}

	return traces, nil
}

func (r *planRuntime) ListPlanAudits(ctx context.Context, scope *agentos.PlanAuditScope) ([]agentos.PlanAuditRecord, error) {
	if r == nil {
		return nil, errPlanRuntimeNotConfigured
	}

	if r.auditStore == nil {
		return nil, errPlanRuntimeAuditStoreRequired
	}

	if err := r.authorizePlanAuditScope(ctx, scope); err != nil {
		return nil, err
	}

	return r.auditStore.ListAuditRecords(ctx, scope)
}

func (r *planRuntime) ListPlanArtifacts(ctx context.Context, scope *agentos.PlanArtifactScope) ([]agentoscore.ArtifactRef, error) {
	if r == nil {
		return nil, errPlanRuntimeNotConfigured
	}

	if r.artifactStore == nil {
		return nil, errPlanRuntimeArtifactStoreRequired
	}

	if err := r.authorizePlanArtifactScope(ctx, scope); err != nil {
		return nil, err
	}

	return r.artifactStore.List(ctx, scope)
}

func (r *planRuntime) GetPlanArtifact(ctx context.Context, scope *agentos.PlanArtifactScope) (agentoscore.Artifact, error) {
	if r == nil {
		return agentoscore.Artifact{}, errPlanRuntimeNotConfigured
	}

	if r.artifactStore == nil {
		return agentoscore.Artifact{}, errPlanRuntimeArtifactStoreRequired
	}

	if scope == nil {
		return agentoscore.Artifact{}, fmt.Errorf("%w: plan artifact scope is required", agentoscore.ErrInvalidPlanScope)
	}

	if scope.ArtifactID == "" {
		return agentoscore.Artifact{}, fmt.Errorf("%w: artifact id is required", agentoscore.ErrInvalidArtifact)
	}

	if err := r.authorizePlanArtifactScope(ctx, scope); err != nil {
		return agentoscore.Artifact{}, err
	}

	ref, payload, err := r.artifactStore.Get(ctx, scope)
	if err != nil {
		return agentoscore.Artifact{}, err
	}

	return agentoscore.Artifact{Ref: ref, Payload: payload}, nil
}

func (r *planRuntime) authorizePlanAuditScope(ctx context.Context, scope *agentos.PlanAuditScope) error {
	if err := agentosplan.ValidatePlanAuditScope(scope); err != nil {
		return err
	}

	return r.authorizePlanScope(ctx, scope.PlanID, scope.AccountID, scope.ProjectID)
}

func (r *planRuntime) authorizePlanArtifactScope(ctx context.Context, scope *agentos.PlanArtifactScope) error {
	if err := agentosplan.ValidatePlanArtifactScope(scope); err != nil {
		return err
	}

	return r.authorizePlanScope(ctx, scope.PlanID, scope.AccountID, scope.ProjectID)
}

func (r *planRuntime) authorizePlanScope(ctx context.Context, planID, accountID, projectID string) error {
	_, _, err := r.authorizePlan(ctx, agentos.PlanRef{
		PlanID:    planID,
		AccountID: accountID,
		ProjectID: projectID,
	})

	return err
}

// RecoverPlanCommands redelivers recoverable RunPlan control-plane commands
// from the durable outbox.
func (r *planRuntime) RecoverPlanCommands(ctx context.Context, limit int) (PlanCommandRecoveryResult, error) {
	if r == nil {
		return PlanCommandRecoveryResult{}, errPlanRuntimeNotConfigured
	}

	reconciler := newPlanCommandReconciler(r.temporalClient, r.taskQueues, r.nexusEndpoint, r.nexusPeers, r.commandStore, r.auditStore, r.planIndex)

	return reconciler.Recover(ctx, limit)
}

func (r *planRuntime) Close() error {
	var errs []error

	if r.closeTemporal && r.temporalClient != nil {
		r.temporalClient.Close()
	}

	if r.postgres != nil {
		r.postgres.Close()
	}

	return errors.Join(errs...)
}

func (r *planRuntime) recordPlanAudit(ctx context.Context, record *agentosplan.AuditRecord) error {
	if r.auditStore == nil {
		return errPlanRuntimeAuditStoreRequired
	}

	_, _, err := r.auditStore.RecordAudit(ctx, record)

	return err
}

func (r *planRuntime) recordPlanCommand(ctx context.Context, command *agentosplan.PlanCommandRecord) (agentosplan.PlanCommandRecord, error) {
	if r.commandStore == nil {
		return agentosplan.PlanCommandRecord{}, errPlanRuntimeCommandStoreRequired
	}

	stored, _, err := r.commandStore.RecordPlanCommand(ctx, command)

	return stored, err
}

func (r *planRuntime) markPlanCommandDelivered(ctx context.Context, command *agentosplan.PlanCommandRecord) error {
	if r.commandStore == nil {
		return errPlanRuntimeCommandStoreRequired
	}

	_, err := r.commandStore.MarkPlanCommandDelivered(ctx, agentosplan.PlanCommandRefFromRecord(command))

	return err
}

func (r *planRuntime) markPlanCommandFailed(ctx context.Context, command *agentosplan.PlanCommandRecord, cause error) error {
	if r.commandStore == nil {
		return errPlanRuntimeCommandStoreRequired
	}

	_, err := r.commandStore.MarkPlanCommandFailed(ctx, agentosplan.PlanCommandRefFromRecord(command), cause.Error())

	return err
}

func planWorkflowID(planID string) string {
	return "agentos-plan-" + planID
}

func (r *planRuntime) executePlanWorkflow(ctx context.Context, spec *agentos.RunPlanSpec) error {
	return executePlanWorkflow(ctx, r.temporalClient, r.taskQueue, r.taskQueues, r.nexusEndpoint, r.nexusPeers, spec)
}

func executePlanWorkflow(
	ctx context.Context,
	temporalClient planTemporalClient,
	taskQueue string,
	taskQueues *TaskQueues,
	nexusEndpoint string,
	nexusPeers map[string]string,
	spec *agentos.RunPlanSpec,
) error {
	if temporalClient == nil {
		return errPlanRuntimeTemporalClientNotConfigured
	}

	if err := taskQueues.Validate(); err != nil {
		return err
	}

	options := client.StartWorkflowOptions{
		ID:                    planWorkflowID(spec.PlanID),
		TaskQueue:             taskQueue,
		TypedSearchAttributes: SearchAttributesForRun(spec.PlanID, "running"),
	}

	_, err := temporalClient.ExecuteWorkflow(ctx, &options, PlanWorkflowName, &planWorkflowInput{
		Spec:            *spec,
		WorkflowVersion: currentPlanWorkflowVersion,
		TaskQueues: agentfwTaskQueues{
			PlanActivity: taskQueues.PlanActivity,
		},
		NexusEndpoint: nexusEndpoint,
		NexusPeers:    nexusPeers,
	})
	if err != nil && !sdktemporal.IsWorkflowExecutionAlreadyStartedError(err) {
		return fmt.Errorf("agentos temporal plan runtime - start plan workflow: %w", err)
	}

	return nil
}
