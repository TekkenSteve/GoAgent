package temporal

import (
	"context"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/planstream"
	artifactrepo "github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"go.temporal.io/sdk/client"
)

var (
	// ErrWorkerConfigRequired reports a missing worker config.
	ErrWorkerConfigRequired = errors.New("agentos temporal worker: config is required")
	// ErrWorkerPostgresURLRequired reports a missing Postgres URL in the worker config.
	ErrWorkerPostgresURLRequired = errors.New("agentos temporal worker: postgres url is required")
	// ErrWorkerArtifactStoreBackendRequired reports a missing artifact store backend in the worker config.
	ErrWorkerArtifactStoreBackendRequired = errors.New("agentos temporal worker: artifact store backend is required")
	// ErrWorkerArtifactStoreBackendUnknown reports an unknown artifact store backend in the worker config.
	ErrWorkerArtifactStoreBackendUnknown = errors.New("agentos temporal worker: artifact store backend is unknown")
	// ErrWorkerArtifactStoreLocalRootRequired reports a missing artifact local root in the worker config.
	ErrWorkerArtifactStoreLocalRootRequired = errors.New("agentos temporal worker: artifact local root is required")
	// ErrWorkerArtifactStoreS3BucketRequired reports a missing artifact S3 bucket in the worker config.
	ErrWorkerArtifactStoreS3BucketRequired = errors.New("agentos temporal worker: artifact s3 bucket is required")
	// ErrWorkerArtifactStoreS3RegionRequired reports a missing artifact S3 region in the worker config.
	ErrWorkerArtifactStoreS3RegionRequired = errors.New("agentos temporal worker: artifact s3 region is required")
	// ErrWorkerArtifactStoreS3AccessKeyRequired reports a missing artifact S3 access key ID in the worker config.
	ErrWorkerArtifactStoreS3AccessKeyRequired = errors.New("agentos temporal worker: artifact s3 access key id is required")
	// ErrWorkerArtifactStoreS3SecretKeyRequired reports a missing artifact S3 secret access key in the worker config.
	ErrWorkerArtifactStoreS3SecretKeyRequired = errors.New("agentos temporal worker: artifact s3 secret access key is required")
)

func newWorkerKit(ctx context.Context, cfg *WorkerConfig) (*WorkerKit, error) {
	resources, err := openWorkerResources(cfg)
	if err != nil {
		return nil, err
	}

	dataPlane, err := newWorkerDataPlane(cfg, resources)
	if err != nil {
		resources.close()

		return nil, err
	}

	infra, err := initWorkerPlanRuntime(ctx, cfg, resources.postgres, resources.temporalClient, dataPlane, resources.logger)
	if err != nil {
		dataPlane.Close()
		resources.close()

		return nil, err
	}

	kit := &WorkerKit{
		runBackendResolver: cfg.RunBackendResolver,
		closeFns:           []func() error{dataPlane.Close},
	}

	configureWorkerPlanRuntime(kit, cfg, resources, infra)

	return kit, nil
}

// NewPlanWorkerKit creates the minimal worker registration kit required by
// the AgentOS RunPlan control plane.
func NewPlanWorkerKit(ctx context.Context, cfg *WorkerConfig) (*PlanWorkerKit, error) {
	resources, err := openWorkerResources(cfg)
	if err != nil {
		return nil, err
	}

	dataPlane, err := newWorkerDataPlane(cfg, resources)
	if err != nil {
		resources.close()

		return nil, err
	}

	infra, err := initWorkerPlanRuntime(ctx, cfg, resources.postgres, resources.temporalClient, dataPlane, resources.logger)
	if err != nil {
		dataPlane.Close()
		resources.close()

		return nil, err
	}

	return &PlanWorkerKit{
		planActivities:        infra.planActivities,
		planCommandReconciler: newPlanCommandReconciler(newPlanTemporalClient(resources.temporalClient), &cfg.TemporalTaskQueues, workerNexusEndpoint(cfg), cfg.NexusPeers, infra.planStore, infra.planStore, infra.planStore),
		closeFns: []func() error{
			infra.planClose,
			dataPlane.Close,
			func() error {
				resources.close()

				return nil
			},
		},
	}, nil
}

type workerResources struct {
	cfg            *WorkerConfig
	logger         *logger.Logger
	postgres       *postgres.Postgres
	temporalClient client.Client
}

func openWorkerResources(cfg *WorkerConfig) (*workerResources, error) {
	if cfg == nil {
		return nil, ErrWorkerConfigRequired
	}

	if cfg.PostgresURL == "" {
		return nil, ErrWorkerPostgresURLRequired
	}

	if err := cfg.TemporalTaskQueues.Validate(); err != nil {
		return nil, err
	}

	if err := validateWorkerArtifactStore(&cfg.ArtifactStore); err != nil {
		return nil, err
	}

	l := logger.New(cfg.LogLevel)

	pg, err := newPostgres(cfg)
	if err != nil {
		return nil, fmt.Errorf("agentos temporal worker - postgres: %w", err)
	}

	fwTemporal := temporalConfig(&RuntimeConfig{
		TemporalAddress:    cfg.TemporalAddress,
		TemporalNamespace:  cfg.TemporalNamespace,
		TemporalTaskQueues: cfg.TemporalTaskQueues,
	})

	temporalClient, err := client.Dial(client.Options{
		HostPort:  fwTemporal.Address,
		Namespace: fwTemporal.Namespace,
	})
	if err != nil {
		pg.Close()

		return nil, fmt.Errorf("agentos temporal worker - temporal client: %w", err)
	}

	return &workerResources{
		cfg:            cfg,
		logger:         l,
		postgres:       pg,
		temporalClient: temporalClient,
	}, nil
}

// newWorkerDataPlane assembles the shared data-plane bus (Centrifugo by
// default, degrading to the in-process memstream bus when no base URL is
// configured) plus the milestone recorder.
func newWorkerDataPlane(cfg *WorkerConfig, resources *workerResources) (*StreamingDataPlane, error) {
	return NewStreamingDataPlane(cfg.StreamCentrifugo, resources.postgres, resources.logger)
}

func (r *workerResources) close() {
	r.temporalClient.Close()

	r.postgres.Close()
}

func configureWorkerPlanRuntime(kit *WorkerKit, cfg *WorkerConfig, resources *workerResources, infra *workerPlanRuntime) {
	kit.planActivities = infra.planActivities
	kit.processActivities = infra.processActivities
	kit.planCommandReconciler = newPlanCommandReconciler(newPlanTemporalClient(resources.temporalClient), &cfg.TemporalTaskQueues, workerNexusEndpoint(cfg), cfg.NexusPeers, infra.planStore, infra.planStore, infra.planStore)
	kit.closeFns = append(
		kit.closeFns,
		func() error {
			resources.temporalClient.Close()

			return nil
		},
		infra.planClose,
		func() error {
			resources.postgres.Close()

			return nil
		},
	)
}

type workerPlanRuntime struct {
	planActivities    *PlanActivities
	processActivities *ProcessActivities
	planClose         func() error
	planStore         *temporalrepo.AgentOSPlanRepo
}

func initWorkerPlanRuntime(ctx context.Context, cfg *WorkerConfig, pg *postgres.Postgres, temporalClient client.Client, dataPlane *StreamingDataPlane, l logger.Interface) (*workerPlanRuntime, error) {
	runBackendIndex := temporalrepo.NewRunBackendIndexRepo(pg)
	planStore := temporalrepo.NewAgentOSPlanRepo(pg)
	blobCfg := artifactBlobConfig(&cfg.ArtifactStore)

	blobStore, err := artifactrepo.NewBlobStore(ctx, &blobCfg)
	if err != nil {
		return nil, fmt.Errorf("agentos temporal worker - artifact blob store: %w", err)
	}

	artifactStore := temporalrepo.NewAgentOSArtifactRepo(pg, blobStore)
	capabilityCatalog := temporalrepo.NewAgentOSCapabilityCatalogRepo(pg)
	artifactSchemaCatalog := temporalrepo.NewAgentOSArtifactSchemaCatalogRepo(pg)

	if err := agentosplan.RegisterCapabilities(ctx, capabilityCatalog, CapabilitiesWithDefaults(cfg.Capabilities)); err != nil {
		return nil, fmt.Errorf("agentos temporal worker - register capabilities: %w", err)
	}

	if err := agentosplan.RegisterArtifactSchemas(ctx, artifactSchemaCatalog, cfg.ArtifactSchemas); err != nil {
		return nil, fmt.Errorf("agentos temporal worker - register artifact schemas: %w", err)
	}

	planEventStream := planstream.New(dataPlane.Publisher, dataPlane.Subscriber)
	processStore := temporalrepo.NewAgentOSProcessRepo(pg)

	planRuntime, err := NewRuntimeWithClient(ctx, &RuntimeConfig{
		TemporalAddress:          cfg.TemporalAddress,
		TemporalNamespace:        cfg.TemporalNamespace,
		TemporalTaskQueues:       cfg.TemporalTaskQueues,
		TemporalExternalBackends: cfg.TemporalExternalBackends,
		HTTPBackends:             cfg.HTTPBackends,
		GRPCBackends:             cfg.GRPCBackends,
		DSHBackends:              cfg.DSHBackends,
		ArtifactStore:            cfg.ArtifactStore,
		Subscriber:               dataPlane.Subscriber,
		Publisher:                dataPlane.Publisher,
		Facts:                    dataPlane.Facts,
		Logger:                   l,
		PlanEventPublisher:       planEventStream,
		PlanEventSubscriber:      planEventStream,
	}, temporalClient, WithRunBackendIndex(runBackendIndex), WithRunAttempts(temporalrepo.NewRunAttemptRepo(pg)), WithRunCommands(temporalrepo.NewRunCommandRepo(pg)), WithRunDispatches(temporalrepo.NewRunDispatchOutboxRepo(pg)))
	if err != nil {
		return nil, fmt.Errorf("agentos temporal worker - plan runtime: %w", err)
	}

	planActivities, err := NewPlanActivitiesWithCatalogAndSchemas(planRuntime, capabilityCatalog, artifactSchemaCatalog, planStore, planEventStream, artifactStore)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("agentos temporal worker - plan activities: %w", err), planRuntime.Close())
	}

	processActivities, err := NewProcessActivities(processStore, processStore)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("agentos temporal worker - process activities: %w", err), planRuntime.Close())
	}

	return &workerPlanRuntime{
		planActivities:    planActivities,
		processActivities: processActivities,
		planClose:         planRuntime.Close,
		planStore:         planStore,
	}, nil
}

func validateWorkerArtifactStore(cfg *ArtifactStoreConfig) error {
	return validateArtifactStoreConfig(cfg, &artifactStoreValidationErrors{
		backendRequired:   ErrWorkerArtifactStoreBackendRequired,
		backendUnknown:    ErrWorkerArtifactStoreBackendUnknown,
		localRootRequired: ErrWorkerArtifactStoreLocalRootRequired,
		s3BucketRequired:  ErrWorkerArtifactStoreS3BucketRequired,
		s3RegionRequired:  ErrWorkerArtifactStoreS3RegionRequired,
		s3AccessRequired:  ErrWorkerArtifactStoreS3AccessKeyRequired,
		s3SecretRequired:  ErrWorkerArtifactStoreS3SecretKeyRequired,
	})
}

func artifactBlobConfig(cfg *ArtifactStoreConfig) artifactrepo.Config {
	return artifactrepo.Config{
		Backend: artifactrepo.Backend(cfg.Backend),
		Local: artifactrepo.LocalConfig{
			Root: cfg.Local.Root,
		},
		S3: artifactrepo.S3Config{
			Bucket:          cfg.S3.Bucket,
			Region:          cfg.S3.Region,
			Endpoint:        cfg.S3.Endpoint,
			AccessKeyID:     cfg.S3.AccessKeyID,
			SecretAccessKey: cfg.S3.SecretAccessKey,
			SessionToken:    cfg.S3.SessionToken,
			ForcePathStyle:  cfg.S3.ForcePathStyle,
		},
	}
}

func newPostgres(cfg *WorkerConfig) (*postgres.Postgres, error) {
	if cfg.PostgresPoolMax > 0 {
		return postgres.New(cfg.PostgresURL, postgres.MaxPoolSize(cfg.PostgresPoolMax))
	}

	return postgres.New(cfg.PostgresURL)
}
