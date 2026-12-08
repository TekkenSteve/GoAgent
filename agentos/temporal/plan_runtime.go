package temporal

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/agentfw/orchestration"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	artifactrepo "github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/client"
	sdktemporal "go.temporal.io/sdk/temporal"
)

type planRuntime struct {
	temporalClient planTemporalClient
	closeTemporal  bool
	postgres       *postgres.Postgres
	planEvents     agentosplan.PlanEventStore
	planLiveEvents agentosplan.PlanEventSubscriber
	planPublisher  agentosplan.PlanEventPublisher
	planIndex      agentosplan.PlanIndex
	artifactStore  agentosplan.ArtifactStore
	commandStore   agentosplan.PlanCommandStore
	auditStore     agentosplan.AuditStore
	taskQueue      string
	taskQueues     *TaskQueues
	nexusEndpoint  string
	nexusPeers     map[string]string
}

var (
	errPlanRuntimePlanIndexRequired      = errors.New("agentos temporal plan runtime: plan index is not configured")
	errPlanRuntimePlanEventStoreRequired = errors.New("agentos temporal plan runtime: plan event store is not configured")
	errPlanRuntimePlanPublisherRequired  = errors.New("agentos temporal plan runtime: plan event publisher is not configured")
	errPlanRuntimeArtifactStoreRequired  = errors.New("agentos temporal plan runtime: artifact store is not configured")
	errPlanRuntimeCommandStoreRequired   = errors.New("agentos temporal plan runtime: plan command store is not configured")
	errPlanRuntimeAuditStoreRequired     = errors.New("agentos temporal plan runtime: audit store is not configured")

	// ErrPlanRuntimePostgresURLRequired reports a missing Postgres URL in the plan runtime config.
	ErrPlanRuntimePostgresURLRequired = errors.New("agentos temporal plan runtime: postgres url is required")
	// ErrPlanRuntimeArtifactStoreBackendRequired reports a missing artifact store backend in the plan runtime config.
	ErrPlanRuntimeArtifactStoreBackendRequired = errors.New("agentos temporal plan runtime: artifact store backend is required")
	// ErrPlanRuntimeArtifactStoreBackendUnknown reports an unknown artifact store backend in the plan runtime config.
	ErrPlanRuntimeArtifactStoreBackendUnknown = errors.New("agentos temporal plan runtime: artifact store backend is unknown")
	// ErrPlanRuntimeArtifactStoreLocalRootRequired reports a missing artifact local root in the plan runtime config.
	ErrPlanRuntimeArtifactStoreLocalRootRequired = errors.New("agentos temporal plan runtime: artifact local root is required")
	// ErrPlanRuntimeArtifactStoreS3BucketRequired reports a missing artifact S3 bucket in the plan runtime config.
	ErrPlanRuntimeArtifactStoreS3BucketRequired = errors.New("agentos temporal plan runtime: artifact s3 bucket is required")
	// ErrPlanRuntimeArtifactStoreS3RegionRequired reports a missing artifact S3 region in the plan runtime config.
	ErrPlanRuntimeArtifactStoreS3RegionRequired = errors.New("agentos temporal plan runtime: artifact s3 region is required")
	// ErrPlanRuntimeArtifactStoreS3AccessKeyRequired reports a missing artifact S3 access key ID in the plan runtime config.
	ErrPlanRuntimeArtifactStoreS3AccessKeyRequired = errors.New("agentos temporal plan runtime: artifact s3 access key id is required")
	// ErrPlanRuntimeArtifactStoreS3SecretKeyRequired reports a missing artifact S3 secret access key in the plan runtime config.
	ErrPlanRuntimeArtifactStoreS3SecretKeyRequired = errors.New("agentos temporal plan runtime: artifact s3 secret access key is required")
)

var (
	errPlanRuntimeConfigRequired              = errors.New("agentos temporal plan runtime: config is required")
	errPlanRuntimeNotConfigured               = errors.New("agentos temporal plan runtime: runtime is not configured")
	errPlanRuntimeNilTemporalClient           = errors.New("agentos temporal plan runtime: nil temporal client")
	errPlanRuntimeTemporalClientNotConfigured = errors.New("agentos temporal plan runtime: temporal client is not configured")
)

const (
	planCommandPayloadSignalType  = "type"
	planCommandPayloadPayload     = "payload"
	planCommandPayloadSentAt      = "sent_at"
	planCommandPayloadOperation   = "operation"
	planCommandPayloadMetadata    = "metadata"
	planCommandPayloadRequestedAt = "requested_at"
)

type planTemporalClient interface {
	ExecuteWorkflow(ctx context.Context, options *client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error)
	SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error
	Close()
}

type planTemporalSDKClient struct {
	client client.Client
}

func newPlanTemporalClient(c client.Client) planTemporalClient {
	return planTemporalSDKClient{client: c}
}

func (c planTemporalSDKClient) ExecuteWorkflow(ctx context.Context, options *client.StartWorkflowOptions, workflow any, args ...any) (client.WorkflowRun, error) {
	return c.client.ExecuteWorkflow(ctx, *options, workflow, args...)
}

func (c planTemporalSDKClient) SignalWorkflow(ctx context.Context, workflowID, runID, signalName string, arg any) error {
	return c.client.SignalWorkflow(ctx, workflowID, runID, signalName, arg)
}

func (c planTemporalSDKClient) Close() {
	c.client.Close()
}

// NewPlanRuntime creates the default Temporal implementation of agentos.PlanRuntime.
func NewPlanRuntime(ctx context.Context, cfg *RuntimeConfig) (agentos.PlanRuntime, error) {
	if err := validatePlanRuntimeConfig(cfg); err != nil {
		return nil, err
	}

	fwTemporal := temporalConfig(cfg)

	c, err := dialTemporalClient(&fwTemporal)
	if err != nil {
		return nil, fmt.Errorf("agentos temporal plan runtime client: %w", err)
	}

	rt, err := newPlanRuntimeWithClient(ctx, cfg, newPlanTemporalClient(c), true)
	if err != nil {
		c.Close()

		return nil, err
	}

	return rt, nil
}

// NewPlanRuntimeWithClient adapts an existing Temporal client to agentos.PlanRuntime.
func NewPlanRuntimeWithClient(ctx context.Context, cfg *RuntimeConfig, c client.Client) (agentos.PlanRuntime, error) {
	if cfg == nil {
		return nil, errPlanRuntimeConfigRequired
	}

	if c == nil {
		return nil, errPlanRuntimeNilTemporalClient
	}

	return newPlanRuntimeWithClient(ctx, cfg, newPlanTemporalClient(c), false)
}

func newPlanRuntimeWithClient(ctx context.Context, cfg *RuntimeConfig, c planTemporalClient, closeTemporal bool) (*planRuntime, error) {
	if err := validatePlanRuntimeConfig(cfg); err != nil {
		return nil, err
	}

	fwTemporal := temporalConfig(cfg)
	rt := &planRuntime{
		temporalClient: c,
		closeTemporal:  closeTemporal,
		taskQueue:      fwTemporal.TaskQueues.PlanControl,
		taskQueues:     &cfg.TemporalTaskQueues,
		nexusEndpoint:  fwTemporal.NexusEndpoint,
		nexusPeers:     fwTemporal.NexusPeers,
	}

	// The live plan event tail rides the assembled data-plane bus (planbus).
	// nil subscriber degrades SubscribePlan to pure Postgres replay below.
	rt.planLiveEvents = cfg.PlanEventSubscriber
	rt.planPublisher = cfg.PlanEventPublisher

	pg, err := newRuntimePostgres(cfg)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("agentos temporal plan runtime postgres: %w", err), rt.Close())
	}

	rt.postgres = pg
	planStore := temporalrepo.NewAgentOSPlanRepo(pg)
	rt.planEvents = planStore
	rt.planIndex = planStore
	rt.commandStore = planStore
	rt.auditStore = planStore

	artifactConfig := artifactBlobConfig(&cfg.ArtifactStore)

	blobStore, err := artifactrepo.NewBlobStore(ctx, &artifactConfig)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("agentos temporal plan runtime artifact store: %w", err), rt.Close())
	}

	rt.artifactStore = temporalrepo.NewAgentOSArtifactRepo(pg, blobStore)

	return rt, nil
}

func (r *planRuntime) validatePlanInput(spec *agentos.RunPlanSpec) error {
	if r == nil {
		return errPlanRuntimeNotConfigured
	}

	if spec == nil {
		return fmt.Errorf("%w: run plan spec is required", agentoscore.ErrInvalidRunPlan)
	}

	if spec.PlanID == "" {
		return fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if spec.AccountID == "" {
		return fmt.Errorf("%w: account id is required", agentoscore.ErrInvalidPlanScope)
	}

	if spec.ProjectID == "" {
		return fmt.Errorf("%w: project id is required", agentoscore.ErrInvalidPlanScope)
	}

	if spec.IdempotencyKey == "" {
		return fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	if r.planIndex == nil {
		return errPlanRuntimePlanIndexRequired
	}

	if r.commandStore == nil {
		return errPlanRuntimeCommandStoreRequired
	}

	if r.auditStore == nil {
		return errPlanRuntimeAuditStoreRequired
	}

	return nil
}

func (r *planRuntime) StartPlan(ctx context.Context, spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, error) {
	if err := r.validatePlanInput(spec); err != nil {
		return agentos.RunPlanStatus{}, err
	}

	prepared := cloneRunPlanSpec(spec)
	status := agentosplan.NewState(&prepared, time.Now().UTC()).Status

	status, created, err := r.planIndex.CreatePlan(ctx, &prepared, &status)
	if err != nil {
		return agentos.RunPlanStatus{}, err
	}

	if !created && status.LifecycleState != agentos.PlanLifecyclePending {
		return status, nil
	}

	record := planStartAuditRecord(&prepared)
	commandRecord := planCommandFromAuditRecord(record)

	command, err := r.recordPlanCommand(ctx, &commandRecord)
	if err != nil {
		return agentos.RunPlanStatus{}, err
	}

	if command.Status == agentosplan.PlanCommandDelivered {
		return status, r.recordPlanAudit(ctx, record)
	}

	if err := r.executePlanWorkflow(ctx, &prepared); err != nil {
		markErr := r.markPlanCommandFailed(ctx, &command, err)

		return agentos.RunPlanStatus{}, errors.Join(err, markErr)
	}

	if err := r.recordPlanAudit(ctx, record); err != nil {
		return agentos.RunPlanStatus{}, err
	}

	if err := r.markPlanCommandDelivered(ctx, &command); err != nil {
		return agentos.RunPlanStatus{}, err
	}

	return status, nil
}

func (r *planRuntime) StatusPlan(ctx context.Context, ref agentos.PlanRef) (agentos.RunPlanStatus, error) {
	_, status, err := r.authorizePlan(ctx, ref)

	return status, err
}

func (r *planRuntime) DescribePlan(ctx context.Context, ref agentos.PlanRef) (agentos.RunPlanDescription, error) {
	spec, status, err := r.authorizePlan(ctx, ref)
	if err != nil {
		return agentos.RunPlanDescription{}, err
	}

	return agentosplan.DescribeRunPlan(&spec, &status)
}

func (r *planRuntime) authorizePlan(ctx context.Context, ref agentos.PlanRef) (agentos.RunPlanSpec, agentos.RunPlanStatus, error) {
	if err := agentosplan.ValidatePlanRef(ref); err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, err
	}

	if r == nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, errPlanRuntimeNotConfigured
	}

	if r.planIndex == nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, errPlanRuntimePlanIndexRequired
	}

	spec, status, exists, err := r.planIndex.GetPlanByRef(ctx, ref)
	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, err
	}

	if !exists {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, ref.PlanID)
	}

	return spec, status, nil
}

func (r *planRuntime) SignalPlan(ctx context.Context, ref agentos.PlanRef, signal *agentoscore.Signal) error {
	if err := agentosplan.ValidatePlanRef(ref); err != nil {
		return err
	}

	if err := agentosplan.ValidatePlanSignal(signal); err != nil {
		return err
	}

	if _, _, err := r.authorizePlan(ctx, ref); err != nil {
		return err
	}

	prepared := clonePlanSignal(signal)
	record := planSignalAuditRecord(ref, &prepared)
	commandRecord := planCommandFromAuditRecord(record)

	command, err := r.recordPlanCommand(ctx, &commandRecord)
	if err != nil {
		return err
	}

	if command.Status == agentosplan.PlanCommandDelivered {
		return r.recordPlanAudit(ctx, record)
	}

	if r.temporalClient == nil {
		err := errPlanRuntimeTemporalClientNotConfigured
		markErr := r.markPlanCommandFailed(ctx, &command, err)

		return errors.Join(err, markErr)
	}

	if err := r.temporalClient.SignalWorkflow(ctx, planWorkflowID(ref.PlanID), "", PlanSignalName, &prepared); err != nil {
		markErr := r.markPlanCommandFailed(ctx, &command, err)

		return errors.Join(fmt.Errorf("agentos temporal plan runtime - signal plan workflow: %w", err), markErr)
	}

	if err := r.recordPlanAudit(ctx, record); err != nil {
		return err
	}

	if err := r.markPlanCommandDelivered(ctx, &command); err != nil {
		return err
	}

	return nil
}

func (r *planRuntime) ControlPlan(ctx context.Context, ref agentos.PlanRef, control *agentoscore.ControlRequest) error {
	if err := r.validateControlPlanRequest(ctx, ref, control); err != nil {
		return err
	}

	prepared := clonePlanControlRequest(control)
	record := planControlAuditRecord(ref, &prepared)
	commandRecord := planCommandFromAuditRecord(record)

	command, err := r.recordPlanCommand(ctx, &commandRecord)
	if err != nil {
		return err
	}

	if command.Status == agentosplan.PlanCommandDelivered {
		return r.recordPlanAudit(ctx, record)
	}

	if err := r.deliverControlPlanCommand(ctx, ref, &prepared, &command); err != nil {
		return err
	}

	if err := r.recordPlanAudit(ctx, record); err != nil {
		return err
	}

	if err := r.markPlanCommandDelivered(ctx, &command); err != nil {
		return err
	}

	return nil
}

// IngestExternalPlanEvent records a backend-originated node event in the
// durable AgentOS plan stream, then publishes the persisted event to live
// subscribers. The backend event ID is scoped to the plan as its idempotency
// key; AgentOS assigns the canonical event sequence and event ID.
func (r *planRuntime) IngestExternalPlanEvent(ctx context.Context, incoming *agentos.ExternalPlanEvent) (agentos.PlanEvent, error) {
	if r == nil {
		return agentos.PlanEvent{}, errPlanRuntimeNotConfigured
	}

	if r.planEvents == nil {
		return agentos.PlanEvent{}, errPlanRuntimePlanEventStoreRequired
	}

	if r.planPublisher == nil {
		return agentos.PlanEvent{}, errPlanRuntimePlanPublisherRequired
	}

	if err := validateExternalPlanEvent(incoming); err != nil {
		return agentos.PlanEvent{}, err
	}

	spec, _, err := r.authorizePlan(ctx, incoming.Plan)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if err := validateExternalPlanNode(&spec, incoming); err != nil {
		return agentos.PlanEvent{}, err
	}

	event := agentos.PlanEvent{
		Event:           incoming.Event,
		PlanID:          incoming.Plan.PlanID,
		AccountID:       incoming.Plan.AccountID,
		ProjectID:       incoming.Plan.ProjectID,
		NodeID:          incoming.NodeID,
		ExternalEventID: incoming.Event.EventID,
	}
	// The durable event store owns this identity. The external identity remains
	// available through ExternalEventID and is used for idempotency.
	event.EventID = ""
	event.Sequence = 0

	stored, err := r.planEvents.AppendPlanEvent(ctx, &event, incoming.Event.EventID)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if err := r.planPublisher.PublishPlanEvent(ctx, &stored); err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("agentos temporal plan runtime: publish ingested event: %w", err)
	}

	return stored, nil
}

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
		TypedSearchAttributes: orchestration.SearchAttributesForRun(spec.PlanID, "running"),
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

func clonePlanSignal(signal *agentoscore.Signal) agentoscore.Signal {
	clone := *signal
	clone.Payload = cloneAnyMap(signal.Payload)

	return clone
}

func clonePlanControlRequest(control *agentoscore.ControlRequest) agentoscore.ControlRequest {
	clone := *control
	clone.Metadata = cloneStringMap(control.Metadata)

	return clone
}

func cloneRunPlanSpec(spec *agentos.RunPlanSpec) agentos.RunPlanSpec {
	if spec == nil {
		return agentos.RunPlanSpec{}
	}

	clone := *spec
	clone.Inputs = cloneAnyMap(spec.Inputs)
	clone.Metadata = cloneStringMap(spec.Metadata)
	clone.Nodes = clonePlanNodeSpecs(spec.Nodes)
	clone.Edges = clonePlanEdgeSpecs(spec.Edges)

	return clone
}

func clonePlanNodeSpecs(nodes []agentos.PlanNodeSpec) []agentos.PlanNodeSpec {
	if nodes == nil {
		return nil
	}

	clone := make([]agentos.PlanNodeSpec, len(nodes))
	for i := range nodes {
		node := nodes[i]
		node.Run = cloneRunSpec(&node.Run)
		node.Inputs = append([]agentos.InputMapping(nil), node.Inputs...)
		node.Outputs = append([]agentos.ArtifactSpec(nil), node.Outputs...)
		node.Conditions = append([]string(nil), node.Conditions...)
		clone[i] = node
	}

	return clone
}

func clonePlanEdgeSpecs(edges []agentos.PlanEdgeSpec) []agentos.PlanEdgeSpec {
	if edges == nil {
		return nil
	}

	clone := make([]agentos.PlanEdgeSpec, len(edges))
	for i := range edges {
		edge := edges[i]
		edge.InputMapping = append([]agentos.InputMapping(nil), edge.InputMapping...)
		clone[i] = edge
	}

	return clone
}

func cloneRunSpec(spec *agentos.RunSpec) agentos.RunSpec {
	if spec == nil {
		return agentos.RunSpec{}
	}

	clone := *spec
	clone.Metadata = cloneStringMap(spec.Metadata)
	clone.Input = cloneAnyMap(spec.Input)

	return clone
}

func cloneStringMap(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}

	clone := make(map[string]string, len(input))
	maps.Copy(clone, input)

	return clone
}

func cloneAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}

	clone := make(map[string]any, len(input))
	for key, value := range input {
		clone[key] = cloneAnyValue(value)
	}

	return clone
}

func cloneAnyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneAnyMap(typed)
	case []any:
		return cloneAnySlice(typed)
	case map[string]string:
		return cloneStringMap(typed)
	case []string:
		return append([]string(nil), typed...)
	default:
		return value
	}
}

func cloneAnySlice(input []any) []any {
	if input == nil {
		return nil
	}

	clone := make([]any, len(input))
	for i := range input {
		clone[i] = cloneAnyValue(input[i])
	}

	return clone
}

func planStartAuditRecord(spec *agentos.RunPlanSpec) *agentosplan.AuditRecord {
	return &agentosplan.AuditRecord{
		PlanID:         spec.PlanID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		Action:         agentosplan.AuditActionPlanStart,
		IdempotencyKey: spec.IdempotencyKey,
		Payload: map[string]any{
			"thread_id":  spec.ThreadID,
			"account_id": spec.AccountID,
			"project_id": spec.ProjectID,
		},
	}
}

func planSignalAuditRecord(ref agentos.PlanRef, signal *agentoscore.Signal) *agentosplan.AuditRecord {
	payload := map[string]any{
		planCommandPayloadSignalType: signal.Type,
		planCommandPayloadPayload:    signal.Payload,
	}
	if !signal.SentAt.IsZero() {
		payload[planCommandPayloadSentAt] = signal.SentAt
	}

	return &agentosplan.AuditRecord{
		PlanID:         ref.PlanID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		ActorID:        signal.ActorID,
		Action:         agentosplan.AuditActionPlanSignal,
		IdempotencyKey: signal.IdempotencyKey,
		Payload:        payload,
	}
}

func planCommandFromAuditRecord(record *agentosplan.AuditRecord) agentosplan.PlanCommandRecord {
	return agentosplan.PlanCommandRecord{
		PlanID:         record.PlanID,
		AccountID:      record.AccountID,
		ProjectID:      record.ProjectID,
		ActorID:        record.ActorID,
		Action:         record.Action,
		IdempotencyKey: record.IdempotencyKey,
		Payload:        record.Payload,
		Status:         agentosplan.PlanCommandPending,
	}
}

func planEventStreamScope(scope *agentos.PlanEventScope) agentos.PlanStreamScope {
	return agentos.PlanStreamScope{
		PlanID:        scope.PlanID,
		AccountID:     scope.AccountID,
		ProjectID:     scope.ProjectID,
		NodeID:        scope.NodeID,
		RunID:         scope.RunID,
		AfterSequence: scope.AfterSequence,
	}
}

func planDebugTraceStreamScope(scope *agentos.PlanDebugTraceScope) agentos.PlanStreamScope {
	return agentos.PlanStreamScope{
		PlanID:        scope.PlanID,
		AccountID:     scope.AccountID,
		ProjectID:     scope.ProjectID,
		NodeID:        scope.NodeID,
		RunID:         scope.RunID,
		AfterSequence: scope.AfterSequence,
	}
}

func validatePlanRuntimeConfig(cfg *RuntimeConfig) error {
	if cfg == nil {
		return errPlanRuntimeConfigRequired
	}

	if err := cfg.TemporalTaskQueues.Validate(); err != nil {
		return err
	}

	if cfg.PostgresURL == "" {
		return ErrPlanRuntimePostgresURLRequired
	}

	return validateArtifactStoreConfig(&cfg.ArtifactStore, &artifactStoreValidationErrors{
		backendRequired:   ErrPlanRuntimeArtifactStoreBackendRequired,
		backendUnknown:    ErrPlanRuntimeArtifactStoreBackendUnknown,
		localRootRequired: ErrPlanRuntimeArtifactStoreLocalRootRequired,
		s3BucketRequired:  ErrPlanRuntimeArtifactStoreS3BucketRequired,
		s3RegionRequired:  ErrPlanRuntimeArtifactStoreS3RegionRequired,
		s3AccessRequired:  ErrPlanRuntimeArtifactStoreS3AccessKeyRequired,
		s3SecretRequired:  ErrPlanRuntimeArtifactStoreS3SecretKeyRequired,
	})
}

func newRuntimePostgres(cfg *RuntimeConfig) (*postgres.Postgres, error) {
	if cfg.PostgresPoolMax > 0 {
		return postgres.New(cfg.PostgresURL, postgres.MaxPoolSize(cfg.PostgresPoolMax))
	}

	return postgres.New(cfg.PostgresURL)
}
