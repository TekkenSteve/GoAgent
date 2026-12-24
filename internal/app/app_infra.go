package app

import (
	"context"
	"fmt"

	agentosroot "github.com/TekkenSteve/GoAgent/agentos"
	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
	"github.com/TekkenSteve/GoAgent/config"
	repostream "github.com/TekkenSteve/GoAgent/internal/adapter/stream"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	goredis "github.com/TekkenSteve/GoAgent/internal/pkg/redis"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	agentfwconfig "github.com/TekkenSteve/GoAgent/internal/temporal/config"
	"github.com/TekkenSteve/GoAgent/internal/usecase/eventing"
	templatepkg "github.com/TekkenSteve/GoAgent/internal/usecase/template"
	"github.com/TekkenSteve/GoAgent/migrations"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
	"github.com/TekkenSteve/GoAgent/pkg/tracing"
)

type appInfrastructure struct {
	pg              *postgres.Postgres
	rdb             *goredis.Redis
	eventIngest     *eventing.Service
	dataPlane       *agentostemporal.StreamingDataPlane
	templateRepo    *temporalrepo.WorkflowTemplateRepo
	runBackendIndex *temporalrepo.RunBackendIndexRepo
	templateUC      *templatepkg.UseCase
	fwCfg           agentfwconfig.Config
}

func (i *appInfrastructure) Close(l *logger.Logger) {
	if i == nil {
		return
	}

	// Stop the projection consumer before the Postgres pool it writes to.
	i.dataPlane.Close()
	i.pg.Close()

	if i.rdb != nil {
		if err := i.rdb.Close(); err != nil {
			l.Error("app - Run - close redis", err)
		}
	}
}

func initInfrastructure(cfg *config.Config, l *logger.Logger) *appInfrastructure {
	fwCfg := agentfwconfig.FromAppConfig(cfg)

	pg, err := postgres.New(cfg.PG.URL, postgres.MaxPoolSize(cfg.PG.PoolMax))
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - postgres.New: %w", err))
	}

	// Refuse to serve against a schema this build does not cover. A library
	// newer than its database fails in ways that do not name the cause; this
	// names it before the first request.
	checkModules, parseErr := migrations.ParseModules(cfg.AgentOS.MigrationModules)
	if parseErr != nil {
		pg.Close()
		l.Fatal(fmt.Errorf("app - Run - parse AGENTOS_MIGRATION_MODULES: %w", parseErr))
	}

	if statuses, schemaErr := agentosroot.CheckModules(postgres.WithSystemTenant(context.Background()), pg.Pool, checkModules...); schemaErr != nil {
		var failed agentosroot.SchemaStatus
		if len(statuses) > 0 {
			failed = statuses[len(statuses)-1]
		}

		pg.Close()
		l.Fatal(fmt.Errorf(
			"app - Run - agentos.CheckModules (module=%s version=%d dirty=%t): %w",
			failed.Module, failed.Version, failed.Dirty, schemaErr,
		))
	}

	templateRepo := temporalrepo.NewWorkflowTemplateRepo(pg)
	runBackendIndex := temporalrepo.NewRunBackendIndexRepo(pg)
	templateUC := templatepkg.New(templateRepo)
	ctx := context.Background()

	rdb, eventDedupeStore := initEventDedupe(ctx, cfg, l, pg)

	// The data plane is the single live transport: Centrifugo by default,
	// degrading to the in-process memstream bus when no base URL is configured
	// (a warning is logged). It feeds the run activities' publisher, the
	// run/plan subscriptions, and the milestone recorder (the durable facts).
	dataPlane, err := agentostemporal.NewStreamingDataPlane(agentostemporal.StreamCentrifugoConfig{
		BaseURL: cfg.StreamCentrifugo.BaseURL,
		APIKey:  cfg.StreamCentrifugo.APIKey,
		// The recorder's milestones queue for the fact log exactly when the
		// backbone drainer is running to publish them — the same condition
		// startAppEventBackbone disables the backbone under.
		EventOutbox: cfg.AgentFW.NatsURL != "",
	}, pg, l)
	if err != nil {
		closeRedisOnInitFailure(rdb, l, "data plane failure")
		pg.Close()
		l.Fatal(fmt.Errorf("app - Run - agentos data plane: %w", err))
	}

	eventIngest, err := eventing.NewService(dataPlane.Publisher, eventDedupeStore)
	if err != nil {
		dataPlane.Close()
		closeRedisOnInitFailure(rdb, l, "eventing.NewService failure")
		pg.Close()
		l.Fatal(fmt.Errorf("app - Run - eventing.NewService: %w", err))
	}

	return &appInfrastructure{
		pg: pg, rdb: rdb, eventIngest: eventIngest, dataPlane: dataPlane,
		templateRepo:    templateRepo,
		runBackendIndex: runBackendIndex, templateUC: templateUC,
		fwCfg: fwCfg,
	}
}

func initEventDedupe(ctx context.Context, cfg *config.Config, l *logger.Logger, pg *postgres.Postgres) (*goredis.Redis, eventing.DedupeStore) {
	if cfg.Redis.URL == "" {
		l.Warn("no Redis URL configured; degrading event dedupe to in-process memory store")

		return nil, repostream.NewMemoryEventDedupeStore()
	}

	rdb, err := goredis.New(ctx, cfg.Redis.URL)
	if err != nil {
		pg.Close()
		l.Fatal(fmt.Errorf("app - Run - redis.New: %w", err))
	}

	return rdb, repostream.NewEventDedupeStore(rdb)
}

func closeRedisOnInitFailure(rdb *goredis.Redis, l *logger.Logger, reason string) {
	if rdb == nil {
		return
	}

	if err := rdb.Close(); err != nil {
		l.Error("app - Run - close redis after "+reason, err)
	}
}

// initTracing creates the OpenTelemetry tracer provider and returns its shutdown function.
func initTracing(ctx context.Context, cfg *config.Config) (func(context.Context) error, error) {
	return tracing.New(ctx, tracing.Config{
		Enabled:     cfg.Tracing.Enabled,
		ServiceName: cfg.App.Name,
		Version:     cfg.App.Version,
		Endpoint:    cfg.Tracing.OTLPEndpoint,
		Insecure:    cfg.Tracing.OTLPInsecure,
		SampleRate:  cfg.Tracing.SampleRate,
	})
}

// shutdownWithLog runs a deferred shutdown function and logs a wrapped error on failure.
func shutdownWithLog(ctx context.Context, l *logger.Logger, shutdown func(context.Context) error) {
	if err := shutdown(ctx); err != nil {
		l.Error(fmt.Errorf("app - Run - shutdownTracing: %w", err))
	}
}
