package temporal

import (
	"context"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	artifactrepo "github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"go.temporal.io/sdk/client"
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

	fwTemporal := temporalConfig(&cfg.BackboneConfig)

	c, err := dialTemporalClient(&fwTemporal)
	if err != nil {
		return nil, fmt.Errorf("agentos temporal plan runtime client: %w", err)
	}

	rt, err := newPlanRuntimeWithClient(ctx, cfg, newPlanTemporalClient(c), temporalClientOwned)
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

	return newPlanRuntimeWithClient(ctx, cfg, newPlanTemporalClient(c), temporalClientShared)
}

type temporalClientOwnership uint8

const (
	temporalClientShared temporalClientOwnership = iota
	temporalClientOwned
)

func newPlanRuntimeWithClient(ctx context.Context, cfg *RuntimeConfig, c planTemporalClient, ownership temporalClientOwnership) (*planRuntime, error) {
	if err := validatePlanRuntimeConfig(cfg); err != nil {
		return nil, err
	}

	fwTemporal := temporalConfig(&cfg.BackboneConfig)
	rt := &planRuntime{
		temporalClient: c,
		closeTemporal:  ownership == temporalClientOwned,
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
