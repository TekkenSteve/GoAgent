package temporal

import (
	"context"
	"errors"
	"fmt"
	"slices"

	agentosroot "github.com/TekkenSteve/GoAgent/agentos"
	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentosproc "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/migrations"
	"go.temporal.io/sdk/client"
)

const _defaultEmbeddedArtifactRoot = ".data/agentos-artifacts"

var (
	// ErrEmbedPostgresURLRequired reports a missing Postgres DSN in OpenEmbeddedHost.
	ErrEmbedPostgresURLRequired = errors.New("agentos temporal embed: postgres url is required")
	// ErrEmbedControlModuleRequired reports that OpenEmbeddedHost was asked to boot
	// without migrations.ModuleControl.
	ErrEmbedControlModuleRequired = errors.New("agentos temporal embed: control module is required")
)

// EmbedOption configures OpenEmbeddedHost using functional options.
type EmbedOption func(*embedConfig)

type embedConfig struct {
	temporalAddress          string
	temporalNamespace        string
	taskQueues               TaskQueues
	nexusEndpoint            string
	postgresPoolMax          int
	modules                  []migrations.Module
	autoMigrate              bool
	artifactStore            ArtifactStoreConfig
	httpBackends             []HTTPBackendConfig
	grpcBackends             []GRPCBackendConfig
	temporalExternalBackends []ExternalBackendConfig
	dshBackends              []DSHBackendConfig
}

// WithEmbedModules selects which independent GoAgent Postgres modules this host
// embeds (e.g. ModuleControl + ModuleGovernance + ModuleRLS). Defaults to
// migrations.AllModules().
func WithEmbedModules(modules ...migrations.Module) EmbedOption {
	return func(c *embedConfig) {
		c.modules = append([]migrations.Module(nil), modules...)
	}
}

// WithEmbedAutoMigrate controls whether OpenEmbeddedHost applies pending
// migrations for the selected modules before checking schema versions.
func WithEmbedAutoMigrate(enabled bool) EmbedOption {
	return func(c *embedConfig) {
		c.autoMigrate = enabled
	}
}

// WithEmbedTemporal overrides the Temporal host:port and namespace.
func WithEmbedTemporal(address, namespace string) EmbedOption {
	return func(c *embedConfig) {
		c.temporalAddress = address
		c.temporalNamespace = namespace
	}
}

// WithEmbedTaskQueues overrides the Temporal task-queue names.
func WithEmbedTaskQueues(queues *TaskQueues) EmbedOption {
	return func(c *embedConfig) {
		if queues != nil {
			c.taskQueues = *queues
		}
	}
}

// WithEmbedArtifactStore configures where large plan artifacts are persisted.
func WithEmbedArtifactStore(cfg *ArtifactStoreConfig) EmbedOption {
	return func(c *embedConfig) {
		if cfg != nil {
			c.artifactStore = *cfg
		}
	}
}

// WithEmbedHTTPBackend registers one external HTTP agent backend.
func WithEmbedHTTPBackend(cfg HTTPBackendConfig) EmbedOption {
	return func(c *embedConfig) {
		c.httpBackends = append(c.httpBackends, cfg)
	}
}

// WithEmbedGRPCBackend registers one external gRPC agent backend.
func WithEmbedGRPCBackend(cfg *GRPCBackendConfig) EmbedOption {
	return func(c *embedConfig) {
		if cfg != nil {
			c.grpcBackends = append(c.grpcBackends, *cfg)
		}
	}
}

// WithEmbedTemporalExternalBackend registers one external Temporal agent backend.
func WithEmbedTemporalExternalBackend(cfg *ExternalBackendConfig) EmbedOption {
	return func(c *embedConfig) {
		if cfg != nil {
			c.temporalExternalBackends = append(c.temporalExternalBackends, *cfg)
		}
	}
}

// WithEmbedDSHBackend registers one DeepSeek Harness SDK backend.
func WithEmbedDSHBackend(cfg *DSHBackendConfig) EmbedOption {
	return func(c *embedConfig) {
		if cfg != nil {
			c.dshBackends = append(c.dshBackends, *cfg)
		}
	}
}

// EmbeddedHost holds an assembled, module-scoped GoAgent control plane ready
// for embedding inside a Go host application (sharing Postgres via search_path
// and a single Temporal client).
type EmbeddedHost struct {
	Modules   []migrations.Module
	Runs      agentos.Runtime
	Plans     agentos.PlanRuntime
	Processes agentosproc.Runtime

	temporalClient client.Client
	closers        []func() error
}

// Close releases all runtimes, pools, and the shared Temporal client opened by
// OpenEmbeddedHost.
func (h *EmbeddedHost) Close() error {
	if h == nil {
		return nil
	}

	var errs []error

	for i := len(h.closers) - 1; i >= 0; i-- {
		if h.closers[i] != nil {
			errs = append(errs, h.closers[i]())
		}
	}

	if h.temporalClient != nil {
		h.temporalClient.Close()
	}

	return errors.Join(errs...)
}

// OpenEmbeddedHost is a one-call Functional-Options builder for Go host
// applications embedding GoAgent. It optionally applies selected module
// migrations, verifies schema compatibility via agentos.CheckModules, opens a
// single shared Temporal client, and assembles Runs, Plans, and (when
// ModuleGovernance is selected) Processes.
func OpenEmbeddedHost(ctx context.Context, postgresURL string, opts ...EmbedOption) (*EmbeddedHost, error) {
	cfg, err := resolveEmbedConfig(postgresURL, opts)
	if err != nil {
		return nil, err
	}

	if cfg.autoMigrate {
		if err := migrations.Up(postgresURL, cfg.modules...); err != nil {
			return nil, fmt.Errorf("agentos temporal embed - migrate up: %w", err)
		}
	}

	if err := verifyEmbeddedSchema(ctx, postgresURL, cfg.modules); err != nil {
		return nil, err
	}

	return dialAndAssembleEmbeddedHost(ctx, postgresURL, cfg)
}

func resolveEmbedConfig(postgresURL string, opts []EmbedOption) (*embedConfig, error) {
	if postgresURL == "" {
		return nil, ErrEmbedPostgresURLRequired
	}

	cfg := &embedConfig{
		taskQueues: DefaultTaskQueues(),
		modules:    migrations.AllModules(),
		artifactStore: ArtifactStoreConfig{
			Backend: ArtifactStoreBackendLocal,
			Local:   LocalArtifactStoreConfig{Root: _defaultEmbeddedArtifactRoot},
		},
	}

	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}

	if len(cfg.modules) == 0 {
		cfg.modules = migrations.AllModules()
	}

	for _, m := range cfg.modules {
		if err := migrations.ValidateModule(m); err != nil {
			return nil, err
		}
	}

	if !slices.Contains(cfg.modules, migrations.ModuleControl) {
		return nil, ErrEmbedControlModuleRequired
	}

	return cfg, nil
}

func verifyEmbeddedSchema(ctx context.Context, postgresURL string, modules []migrations.Module) error {
	pg, err := postgres.New(postgresURL, postgres.MaxPoolSize(1))
	if err != nil {
		return fmt.Errorf("agentos temporal embed - postgres: %w", err)
	}
	defer pg.Close()

	if _, err := agentosroot.CheckModules(ctx, pg.Pool, modules...); err != nil {
		return fmt.Errorf("agentos temporal embed - check schema: %w", err)
	}

	return nil
}

func dialAndAssembleEmbeddedHost(ctx context.Context, postgresURL string, cfg *embedConfig) (*EmbeddedHost, error) {
	rtCfg := RuntimeConfig{
		TemporalAddress:          cfg.temporalAddress,
		TemporalNamespace:        cfg.temporalNamespace,
		TemporalTaskQueues:       cfg.taskQueues,
		NexusEndpoint:            cfg.nexusEndpoint,
		PostgresURL:              postgresURL,
		PostgresPoolMax:          cfg.postgresPoolMax,
		ArtifactStore:            cfg.artifactStore,
		HTTPBackends:             cfg.httpBackends,
		GRPCBackends:             cfg.grpcBackends,
		TemporalExternalBackends: cfg.temporalExternalBackends,
		DSHBackends:              cfg.dshBackends,
	}

	fwTemporal := temporalConfig(&rtCfg)
	if err := fwTemporal.TaskQueues.Validate(); err != nil {
		return nil, err
	}

	temporalClient, err := client.Dial(client.Options{
		HostPort:  fwTemporal.Address,
		Namespace: fwTemporal.Namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("agentos temporal embed - temporal client: %w", err)
	}

	host := &EmbeddedHost{
		Modules:        append([]migrations.Module(nil), cfg.modules...),
		temporalClient: temporalClient,
	}

	runs, err := NewRuntimeWithClient(ctx, &rtCfg, temporalClient)
	if err != nil {
		return nil, errors.Join(err, host.Close())
	}

	host.Runs = runs
	host.closers = append(host.closers, closeIfCloser(runs))

	plans, err := NewPlanRuntimeWithClient(ctx, &rtCfg, temporalClient)
	if err != nil {
		return nil, errors.Join(err, host.Close())
	}

	host.Plans = plans
	host.closers = append(host.closers, closeIfCloser(plans))

	if slices.Contains(cfg.modules, migrations.ModuleGovernance) {
		processes, err := NewProcessRuntimeWithClient(ctx, &rtCfg, temporalClient)
		if err != nil {
			return nil, errors.Join(err, host.Close())
		}

		host.Processes = processes
		host.closers = append(host.closers, closeIfCloser(processes))
	}

	return host, nil
}

func closeIfCloser(v any) func() error {
	if closer, ok := v.(interface{ Close() error }); ok {
		return closer.Close
	}

	return nil
}
