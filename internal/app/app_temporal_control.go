package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentosplatform "github.com/TekkenSteve/GoAgent/agentos/platform"
	agentosproc "github.com/TekkenSteve/GoAgent/agentos/process"
	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
	"github.com/TekkenSteve/GoAgent/config"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/planstream"
	artifactrepo "github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	restapiv1 "github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	agentfwconfig "github.com/TekkenSteve/GoAgent/internal/temporal/config"
	agentfwruntime "github.com/TekkenSteve/GoAgent/internal/temporal/runtime"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosaction"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosbatch"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosledger"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosprojection"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

var (
	errAppRunPlanCmdRecoveryNoImplementation = errors.New("app - Run - agentos plan command recovery: plan runtime does not implement recovery")
	errAppRunPlanWorkerQueueUnconfigured     = errors.New("app - Run - agentos plan worker task queue is not configured")
	errAppProcessWorkerQueueUnconfigured     = errors.New("app - Run - agentos process worker task queue is not configured")
	errAppRunNexusWorkerQueueUnconfigured    = errors.New("app - Run - agentos nexus worker task queue is not configured")
	errAppRunBackendResolverUnsupported      = errors.New("app - Run - agentos runtime does not expose backend resolution for run supervision")
)

// temporalComponents holds the initialized components returned by initTemporalComponents.
type temporalComponents struct {
	runtime             *agentfwruntime.TemporalRuntime
	agentOSRuntime      agentos.Runtime
	planRuntime         agentos.PlanRuntime
	platformRuntime     agentosplatform.Runtime
	approvalExpiry      *agentosaction.Runtime
	closePlanRuntime    func() error
	closeProcessRuntime func() error
	planRecovery        *agentostemporal.PlanCommandRecoveryLoop
	planMetrics         *agentosplan.PlanMetricsExporterLoop
	cancelWorkflow      restapiv1.CancelWorkflowFn
	signalWorkflow      restapiv1.SignalWorkflowFn
}

// Stop releases background loops and Temporal-owned runtime resources created
// by initTemporalComponents. Stop order stops producers first, then closes
// plan/runtime clients.
func (c *temporalComponents) Stop(l logger.Interface) {
	if c == nil {
		return
	}

	if c.planMetrics != nil {
		c.planMetrics.Stop()
	}

	if c.planRecovery != nil {
		c.planRecovery.Stop()
	}

	if c.closePlanRuntime != nil {
		if err := c.closePlanRuntime(); err != nil {
			l.Error(fmt.Errorf("app - Run - close agentos plan runtime: %w", err))
		}
	}

	if c.closeProcessRuntime != nil {
		if err := c.closeProcessRuntime(); err != nil {
			l.Error(fmt.Errorf("app - Run - close agentos process runtime: %w", err))
		}
	}

	if c.runtime != nil {
		c.runtime.Close()
	}
}

type planInfrastructure struct {
	planStore             *temporalrepo.AgentOSPlanRepo
	planEventStream       *planstream.PlanEventStream
	artifactStore         *temporalrepo.AgentOSArtifactRepo
	capabilityCatalog     *temporalrepo.AgentOSCapabilityCatalogRepo
	artifactSchemaCatalog *temporalrepo.AgentOSArtifactSchemaCatalogRepo
}

type agentOSProcessPlatformRuntimes struct {
	processRuntime agentosproc.Runtime
	ledgerRuntime  agentosproc.LedgerRuntime
	// actionRuntime keeps the concrete type: the platform runtime embeds it
	// as the public GovernedActionRuntime, while the app's approval-expiry
	// sweep drives ExpirePendingApprovals, which lives below that contract.
	actionRuntime       *agentosaction.Runtime
	worksetRuntime      agentosproc.BatchRuntime
	projectionRuntime   agentosproc.ProjectionRuntime
	closeProcessRuntime func() error
}

type agentOSProcessPlatformStores struct {
	processStore *temporalrepo.AgentOSProcessRepo
	ledgerStore  *temporalrepo.AgentOSLedgerRepo
	actionStore  *temporalrepo.AgentOSActionRepo
	worksetStore *temporalrepo.AgentOSWorksetRepo
}

func initTemporalComponents(l *logger.Logger, cfg *config.Config, infra *appInfrastructure) *temporalComponents {
	fwCfg := &infra.fwCfg

	runtime, err := agentfwruntime.NewTemporalRuntime(&fwCfg.Temporal)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentfw.NewTemporalRuntime: %w", err))
	}

	signalWorkflow := func(ctx context.Context, workflowID, signalName string, arg any) error {
		return runtime.Client.SignalWorkflow(ctx, workflowID, "", signalName, arg)
	}
	cancelWorkflow := func(ctx context.Context, workflowID string) error {
		return runtime.Client.CancelWorkflow(ctx, workflowID, "")
	}

	agentOSRuntime := newAgentOSControlRuntime(&controlRuntimeDeps{
		logger:          l,
		cfg:             cfg,
		fwCfg:           fwCfg,
		runtime:         runtime,
		pg:              infra.pg,
		runBackendIndex: infra.runBackendIndex,
		dataPlane:       infra.dataPlane,
	})

	planInfra := initPlanInfrastructure(l, cfg, infra.pg, infra.dataPlane)
	registerAgentOSSchemas(l, cfg, planInfra.capabilityCatalog, planInfra.artifactSchemaCatalog)
	_, planRuntime, processPlatform, planRecovery, planMetrics := setupPlanRuntime(&planRuntimeSetupDeps{
		agentOSRuntime: agentOSRuntime,
		planInfra:      planInfra,
		fwCfg:          fwCfg,
		cfg:            cfg,
		runtime:        runtime,
		logger:         l,
	})

	return &temporalComponents{
		runtime:             runtime,
		agentOSRuntime:      agentOSRuntime,
		planRuntime:         planRuntime,
		platformRuntime:     processPlatform.platformRuntime(agentOSRuntime, planRuntime),
		approvalExpiry:      processPlatform.actionRuntime,
		closePlanRuntime:    closeAgentOSPlanRuntime(planRuntime),
		closeProcessRuntime: processPlatform.closeProcessRuntime,
		planRecovery:        planRecovery,
		planMetrics:         planMetrics,
		cancelWorkflow:      cancelWorkflow,
		signalWorkflow:      signalWorkflow,
	}
}

func initPlanInfrastructure(l *logger.Logger, cfg *config.Config, pg *postgres.Postgres, dataPlane *agentostemporal.StreamingDataPlane) *planInfrastructure {
	artifactStoreCfg := cfg.AgentOS.ArtifactStoreConfig()
	blobCfg := appArtifactBlobConfig(&artifactStoreCfg)

	blobStore, err := artifactrepo.NewBlobStore(context.Background(), &blobCfg)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - artifact store: %w", err))
	}

	return &planInfrastructure{
		planStore:             temporalrepo.NewAgentOSPlanRepo(pg),
		planEventStream:       planstream.New(dataPlane.Publisher, dataPlane.Subscriber),
		artifactStore:         temporalrepo.NewAgentOSArtifactRepo(pg, blobStore),
		capabilityCatalog:     temporalrepo.NewAgentOSCapabilityCatalogRepo(pg),
		artifactSchemaCatalog: temporalrepo.NewAgentOSArtifactSchemaCatalogRepo(pg),
	}
}

func registerAgentOSSchemas(l *logger.Logger, cfg *config.Config, capabilityCatalog *temporalrepo.AgentOSCapabilityCatalogRepo, artifactSchemaCatalog *temporalrepo.AgentOSArtifactSchemaCatalogRepo) {
	capabilities, err := cfg.AgentOS.Capabilities()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos capabilities: %w", err))
	}

	if err := agentosplan.RegisterCapabilities(context.Background(), capabilityCatalog, agentostemporal.CapabilitiesWithDefaults(capabilities)); err != nil {
		l.Fatal(fmt.Errorf("app - Run - register agentos capabilities: %w", err))
	}

	artifactSchemas, err := cfg.AgentOS.ArtifactSchemas()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos artifact schemas: %w", err))
	}

	if err := agentosplan.RegisterArtifactSchemas(context.Background(), artifactSchemaCatalog, artifactSchemas); err != nil {
		l.Fatal(fmt.Errorf("app - Run - register agentos artifact schemas: %w", err))
	}
}

type planRuntimeSetupDeps struct {
	agentOSRuntime agentos.Runtime
	planInfra      *planInfrastructure
	fwCfg          *agentfwconfig.Config
	cfg            *config.Config
	runtime        *agentfwruntime.TemporalRuntime
	logger         *logger.Logger
}

func setupPlanRuntime(deps *planRuntimeSetupDeps) (*agentostemporal.PlanActivities, agentos.PlanRuntime, *agentOSProcessPlatformRuntimes, *agentostemporal.PlanCommandRecoveryLoop, *agentosplan.PlanMetricsExporterLoop) {
	l := deps.logger
	cfg := deps.cfg
	fwCfg := deps.fwCfg
	planInfra := deps.planInfra
	runtime := deps.runtime

	planActivities, err := agentostemporal.NewPlanActivitiesWithCatalogAndSchemas(
		deps.agentOSRuntime,
		planInfra.capabilityCatalog,
		planInfra.artifactSchemaCatalog,
		planInfra.planStore,
		planInfra.planEventStream,
		planInfra.artifactStore,
	)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos plan activities: %w", err))
	}

	stores := newAgentOSProcessPlatformStores(planInfra.planStore.Postgres)

	processActivities, err := agentostemporal.NewProcessActivities(stores.processStore, stores.processStore)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos process activities: %w", err))
	}

	planRuntimeConfig := buildPlanRuntimeConfig(cfg, fwCfg, planInfra, l)

	planRuntime, err := agentostemporal.NewPlanRuntimeWithClient(context.Background(), &planRuntimeConfig, runtime.Client)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos temporal plan runtime: %w", err))
	}

	processPlatform := newAgentOSProcessPlatformRuntimes(l, &planRuntimeConfig, runtime, stores)

	registrar := agentOSRegistrar{
		planActivities:    planActivities,
		processActivities: processActivities,
	}

	if err := agentfwruntime.StartWorker(runtime, registrar); err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentfw.StartWorker: %w", err))
	}

	l.Info("app - Run - agent framework workers started on task queues: %v", fwCfg.Temporal.TaskQueues.QueueNames())
	planRecovery := startAgentOSPlanCommandRecovery(l, &cfg.AgentOS, planRuntime)
	planMetrics := startAgentOSPlanMetricsExporter(l, cfg, planInfra.planStore)

	return planActivities, planRuntime, processPlatform, planRecovery, planMetrics
}

func buildPlanRuntimeConfig(cfg *config.Config, fwCfg *agentfwconfig.Config, planInfra *planInfrastructure, l *logger.Logger) agentostemporal.RuntimeConfig {
	planRuntimeCfg := cfg.AgentOS.ArtifactStoreConfig()

	nexusPeers, err := cfg.AgentFW.NexusPeers()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - nexus peers: %w", err))
	}

	return agentostemporal.RuntimeConfig{
		TemporalAddress:   fwCfg.Temporal.Address,
		TemporalNamespace: fwCfg.Temporal.Namespace,
		// The plan caller must address the endpoint this deployment actually
		// registered; leaving it empty silently falls back to the framework
		// default and breaks every plan node when the endpoint differs.
		NexusEndpoint:       fwCfg.Temporal.NexusEndpoint,
		NexusPeers:          nexusPeers,
		TemporalTaskQueues:  agentOSTemporalTaskQueues(&fwCfg.Temporal.TaskQueues),
		PostgresURL:         cfg.PG.URL,
		PostgresPoolMax:     cfg.PG.PoolMax,
		PlanEventPublisher:  planInfra.planEventStream,
		PlanEventSubscriber: planInfra.planEventStream,
		ArtifactStore:       appAgentOSArtifactStoreConfig(&planRuntimeCfg),
	}
}

func newAgentOSProcessPlatformStores(pg *postgres.Postgres) agentOSProcessPlatformStores {
	return agentOSProcessPlatformStores{
		processStore: temporalrepo.NewAgentOSProcessRepo(pg),
		ledgerStore:  temporalrepo.NewAgentOSLedgerRepo(pg),
		actionStore:  temporalrepo.NewAgentOSActionRepo(pg),
		worksetStore: temporalrepo.NewAgentOSWorksetRepo(pg),
	}
}

func newAgentOSProcessPlatformRuntimes(l *logger.Logger, cfg *agentostemporal.RuntimeConfig, runtime *agentfwruntime.TemporalRuntime, stores agentOSProcessPlatformStores) *agentOSProcessPlatformRuntimes {
	processRuntime, err := agentostemporal.NewProcessRuntimeWithClient(context.Background(), cfg, runtime.Client)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos temporal process runtime: %w", err))
	}

	ledgerRuntime, err := agentosledger.NewRuntime(stores.ledgerStore)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos ledger runtime: %w", err))
	}

	actionRuntime, err := agentosaction.NewRuntime(stores.actionStore)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos action runtime: %w", err))
	}

	worksetRuntime, err := agentosbatch.NewRuntime(stores.worksetStore)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos workset runtime: %w", err))
	}

	projectionRuntime := newAgentOSProjectionRuntime(l, stores)

	return &agentOSProcessPlatformRuntimes{
		processRuntime:      processRuntime,
		ledgerRuntime:       ledgerRuntime,
		actionRuntime:       actionRuntime,
		worksetRuntime:      worksetRuntime,
		projectionRuntime:   projectionRuntime,
		closeProcessRuntime: closeAgentOSProcessRuntime(processRuntime),
	}
}

func newAgentOSProjectionRuntime(l *logger.Logger, stores agentOSProcessPlatformStores) agentosproc.ProjectionRuntime {
	projectionRuntime, err := agentosprojection.NewRuntime(agentosprojection.Config{
		Processes: stores.processStore,
		Ledger:    stores.ledgerStore,
		Actions:   stores.actionStore,
		Worksets:  stores.worksetStore,
	})
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos projection runtime: %w", err))
	}

	return projectionRuntime
}

type controlRuntimeDeps struct {
	logger          logger.Interface
	cfg             *config.Config
	fwCfg           *agentfwconfig.Config
	runtime         *agentfwruntime.TemporalRuntime
	pg              *postgres.Postgres
	runBackendIndex *temporalrepo.RunBackendIndexRepo
	dataPlane       *agentostemporal.StreamingDataPlane
}

func newAgentOSControlRuntime(deps *controlRuntimeDeps) agentos.Runtime {
	l := deps.logger
	cfg := deps.cfg
	fwCfg := deps.fwCfg
	dataPlane := deps.dataPlane

	agentOSRuntime, err := agentostemporal.NewRuntimeWithClient(
		context.Background(), &agentostemporal.RuntimeConfig{
			TemporalAddress:          fwCfg.Temporal.Address,
			TemporalNamespace:        fwCfg.Temporal.Namespace,
			TemporalTaskQueues:       agentOSTemporalTaskQueues(&fwCfg.Temporal.TaskQueues),
			Subscriber:               dataPlane.Subscriber,
			Publisher:                dataPlane.Publisher,
			Facts:                    dataPlane.Facts,
			Logger:                   l,
			TemporalExternalBackends: temporalExternalBackends(l, cfg),
			HTTPBackends:             httpBackends(l, cfg),
			GRPCBackends:             grpcBackends(l, cfg),
			DSHBackends:              dshBackends(l, cfg),
		}, deps.runtime.Client,
		agentostemporal.WithRunBackendIndex(deps.runBackendIndex),
		agentostemporal.WithRunAttempts(temporalrepo.NewRunAttemptRepo(deps.pg)),
		agentostemporal.WithRunCommands(temporalrepo.NewRunCommandRepo(deps.pg)),
		agentostemporal.WithRunDispatches(temporalrepo.NewRunDispatchOutboxRepo(deps.pg)),
		agentostemporal.WithRunBackendSelector(backendSelector(l, cfg)),
	)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos temporal runtime: %w", err))
	}

	return agentOSRuntime
}

func startAgentOSPlanMetricsExporter(l logger.Interface, cfg *config.Config, planStore *temporalrepo.AgentOSPlanRepo) *agentosplan.PlanMetricsExporterLoop {
	if !cfg.Metrics.Enabled || !cfg.AgentOS.PlanMetricsExporterEnabled {
		return nil
	}

	exporter, err := agentosplan.NewPlanMetricsExporter(&agentosplan.PlanMetricsExporterConfig{
		ExporterID:  cfg.AgentOS.PlanMetricsExporterID,
		PlanRefs:    planStore,
		Plans:       planStore,
		PlanEvents:  planStore,
		Checkpoints: planStore,
		Sink:        planStore,
		BatchSize:   cfg.AgentOS.PlanMetricsExporterBatchSize,
	})
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos plan metrics exporter: %w", err))
	}

	loop, err := agentosplan.StartPlanMetricsExporterLoop(
		postgres.WithSystemTenant(context.Background()),
		exporter,
		&agentosplan.PlanMetricsExporterLoopConfig{
			Interval: time.Duration(cfg.AgentOS.PlanMetricsExporterIntervalSeconds) * time.Second,
			Scope: agentosplan.PlanRefScope{
				Limit: cfg.AgentOS.PlanMetricsExporterPlanLimit,
			},
			ExportImmediately: cfg.AgentOS.PlanMetricsExporterImmediateOnWorkerRun,
		},
		planMetricsExporterLogger{logger: l},
	)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos plan metrics exporter: %w", err))
	}

	return loop
}

type planMetricsExporterLogger struct {
	logger logger.Interface
}

func (l planMetricsExporterLogger) PlanMetricsExportSucceeded(result agentosplan.PlanMetricsExportResult) {
	if result.PlansScanned == 0 && result.EventsScanned == 0 {
		l.logger.Debug("app - Run - agentos plan metrics exporter: no plan events to export")

		return
	}

	l.logger.Info(
		"app - Run - agentos plan metrics exporter: plans=%d events=%d samples=%d checkpoints=%d",
		result.PlansScanned,
		result.EventsScanned,
		result.SamplesRecorded,
		result.CheckpointsSaved,
	)
}

func (l planMetricsExporterLogger) PlanMetricsExportFailed(err error) {
	l.logger.Error(fmt.Errorf("app - Run - agentos plan metrics exporter: %w", err))
}

func startAgentOSPlanCommandRecovery(l logger.Interface, cfg *config.AgentOS, planRuntime agentos.PlanRuntime) *agentostemporal.PlanCommandRecoveryLoop {
	if !cfg.PlanCommandRecoveryEnabled {
		return nil
	}

	recoverer, ok := planRuntime.(agentostemporal.PlanCommandRecoverer)
	if !ok {
		l.Fatal(errAppRunPlanCmdRecoveryNoImplementation)
	}

	loop, err := agentostemporal.StartPlanCommandRecovery(
		postgres.WithSystemTenant(context.Background()),
		recoverer,
		agentostemporal.PlanCommandRecoveryLoopConfig{
			Interval:           time.Duration(cfg.PlanCommandRecoveryIntervalSeconds) * time.Second,
			Limit:              cfg.PlanCommandRecoveryLimit,
			RecoverImmediately: cfg.PlanCommandRecoveryImmediateOnWorkerRun,
		},
		planCommandRecoveryLogger{logger: l},
	)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - agentos plan command recovery: %w", err))
	}

	return loop
}

type planCommandRecoveryLogger struct {
	logger logger.Interface
}

func (l planCommandRecoveryLogger) PlanCommandRecoverySucceeded(result agentostemporal.PlanCommandRecoveryResult) {
	if result.Scanned == 0 {
		l.logger.Debug("app - Run - agentos plan command recovery: no recoverable commands")

		return
	}

	l.logger.Info("app - Run - agentos plan command recovery: scanned=%d delivered=%d failed=%d", result.Scanned, result.Delivered, result.Failed)
}

func (l planCommandRecoveryLogger) PlanCommandRecoveryFailed(err error) {
	l.logger.Error(fmt.Errorf("app - Run - agentos plan command recovery: %w", err))
}

type agentOSRegistrar struct {
	planActivities    *agentostemporal.PlanActivities
	processActivities *agentostemporal.ProcessActivities
}

func (r agentOSRegistrar) RegisterWorkflows(rt *agentfwruntime.TemporalRuntime) error {
	planWorker, ok := rt.WorkerFor(rt.TaskQueues.PlanControl)
	if !ok || planWorker == nil {
		return fmt.Errorf("%w: plan control task queue %q", errAppRunPlanWorkerQueueUnconfigured, rt.TaskQueues.PlanControl)
	}

	if err := agentostemporal.RegisterPlanWorkflow(planWorker); err != nil {
		return err
	}

	// The Nexus run bridge is a router: it owns its own queue so Nexus routing
	// scales and deploys independently of plan execution, and its endpoint
	// (AGENTFW_TEMPORAL_NEXUS_ENDPOINT) targets that queue. Run starts still
	// execute on the plan-activity queue.
	nexusWorker, ok := rt.WorkerFor(rt.TaskQueues.Nexus)
	if !ok || nexusWorker == nil {
		return fmt.Errorf("%w: nexus task queue %q", errAppRunNexusWorkerQueueUnconfigured, rt.TaskQueues.Nexus)
	}

	if err := agentostemporal.RegisterNexusRunService(nexusWorker, r.planActivities.Runtime, rt.TaskQueues.PlanActivity); err != nil {
		return err
	}

	return r.registerProcessWorkloads(rt)
}

// registerProcessWorkloads installs the process workflow and the run
// supervisor that owns external-backend runs (HTTP, gRPC, DSH), so their
// control plane is Temporal primitives instead of backend I/O on the caller's
// path.
func (r agentOSRegistrar) registerProcessWorkloads(rt *agentfwruntime.TemporalRuntime) error {
	processWorker, ok := rt.WorkerFor(rt.TaskQueues.ProcessControl)
	if !ok || processWorker == nil {
		return fmt.Errorf("%w: process control task queue %q", errAppProcessWorkerQueueUnconfigured, rt.TaskQueues.ProcessControl)
	}

	if err := agentostemporal.RegisterProcessWorkflow(processWorker); err != nil {
		return err
	}

	resolver, ok := r.planActivities.Runtime.(agentostemporal.BackendResolver)
	if !ok {
		return errAppRunBackendResolverUnsupported
	}

	return agentostemporal.RegisterRunSupervisor(processWorker, resolver)
}

func (r agentOSRegistrar) RegisterActivities(rt *agentfwruntime.TemporalRuntime) error {
	planWorker, ok := rt.WorkerFor(rt.TaskQueues.PlanActivity)
	if !ok || planWorker == nil {
		return fmt.Errorf("%w: plan activity task queue %q", errAppRunPlanWorkerQueueUnconfigured, rt.TaskQueues.PlanActivity)
	}

	if err := agentostemporal.RegisterPlanActivities(planWorker, r.planActivities); err != nil {
		return err
	}

	if err := agentostemporal.RegisterNexusRunActivities(planWorker, r.planActivities.Runtime, r.planActivities.PlanNodeStarter); err != nil {
		return err
	}

	processWorker, ok := rt.WorkerFor(rt.TaskQueues.ProcessActivity)
	if !ok || processWorker == nil {
		return fmt.Errorf("%w: process activity task queue %q", errAppProcessWorkerQueueUnconfigured, rt.TaskQueues.ProcessActivity)
	}

	return agentostemporal.RegisterProcessActivities(processWorker, r.processActivities)
}

func closeAgentOSPlanRuntime(planRuntime agentos.PlanRuntime) func() error {
	closeable, ok := planRuntime.(interface {
		Close() error
	})
	if !ok {
		return nil
	}

	return closeable.Close
}

func closeAgentOSProcessRuntime(processRuntime agentosproc.Runtime) func() error {
	closeable, ok := processRuntime.(interface {
		Close() error
	})
	if !ok {
		return nil
	}

	return closeable.Close
}

func agentOSTemporalTaskQueues(taskQueues *agentfwconfig.TaskQueues) agentostemporal.TaskQueues {
	return agentostemporal.TaskQueues{
		PlanControl:     taskQueues.PlanControl,
		PlanActivity:    taskQueues.PlanActivity,
		ProcessControl:  taskQueues.ProcessControl,
		ProcessActivity: taskQueues.ProcessActivity,
		NativeControl:   taskQueues.NativeControl,
		NativeLLM:       taskQueues.NativeLLM,
		NativeTool:      taskQueues.NativeTool,
		Stream:          taskQueues.Stream,
		Nexus:           taskQueues.Nexus,
	}
}
