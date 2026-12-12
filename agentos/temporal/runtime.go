package temporal

import (
	"context"
	"errors"
	"fmt"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosstream "github.com/TekkenSteve/GoAgent/agentos/stream"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/streamadapter"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
	"go.temporal.io/sdk/client"
)

type runtime struct {
	temporalClient client.Client
	closeTemporal  bool
	router         *agentosruntime.Router
	// backends is the supervised view the router resolves runs through;
	// rawBackends keeps the undecorated backends the run supervisor activities
	// use, so applying a control cannot route back into the supervisor that
	// issued it.
	backends    *agentosruntime.Registry
	rawBackends *agentosruntime.Registry
	closers     []func() error
}

// BackendResolver resolves a backend ref to its undecorated implementation.
// Run supervisor activities use it to reach the backend directly.
type BackendResolver interface {
	ResolveBackend(ref agentos.BackendRef) (agentosruntime.AgentBackend, error)
}

// ResolveBackend returns the undecorated backend registered for ref.
func (r *runtime) ResolveBackend(ref agentos.BackendRef) (agentosruntime.AgentBackend, error) {
	if r == nil || r.rawBackends == nil {
		return nil, errRuntimeNotConfigured
	}

	return r.rawBackends.Get(ref)
}

type runtimeRunBackendIndexFactory func(cfg *RuntimeConfig) (RunBackendIndex, func() error, error)

type runtimeRunAttemptStoreFactory func(cfg *RuntimeConfig) (agentosruntime.RunAttemptStore, func() error, error)

type runtimeRunCommandStoreFactory func(cfg *RuntimeConfig) (agentosruntime.RunCommandStore, func() error, error)

type runtimeRunDispatchOutboxFactory func(cfg *RuntimeConfig) (agentosruntime.RunDispatchOutbox, func() error, error)

var (
	// ErrRuntimePostgresURLRequired reports a missing Postgres URL in the runtime config.
	ErrRuntimePostgresURLRequired = errors.New("agentos temporal runtime: postgres url is required")

	errRuntimeConfigRequired          = errors.New("agentos temporal runtime: config is required")
	errRuntimeNilTemporalClient       = errors.New("agentos temporal runtime: nil temporal client")
	errRuntimeNotConfigured           = errors.New("agentos temporal runtime: runtime is not configured")
	errRuntimeRunBackendIndexRequired = errors.New("agentos temporal runtime: run backend index is required")
	errRuntimeRunAttemptsRequired     = errors.New("agentos temporal runtime: run attempt store is required")
	errRuntimeRunCommandsRequired     = errors.New("agentos temporal runtime: run command store is required")
	errRuntimeRunDispatchesRequired   = errors.New("agentos temporal runtime: run dispatch outbox is required")
)

func runtimeRunBackendIndexFromPostgres(cfg *RuntimeConfig) (backend RunBackendIndex, cleanup func() error, err error) {
	if cfg.PostgresURL == "" {
		return nil, nil, ErrRuntimePostgresURLRequired
	}

	pg, err := newRuntimePostgres(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("agentos temporal runtime postgres: %w", err)
	}

	return temporalrepo.NewRunBackendIndexRepo(pg), func() error {
		pg.Close()

		return nil
	}, nil
}

func runtimeRunAttemptStoreFromPostgres(cfg *RuntimeConfig) (store agentosruntime.RunAttemptStore, cleanup func() error, err error) {
	if cfg.PostgresURL == "" {
		return nil, nil, ErrRuntimePostgresURLRequired
	}

	pg, err := newRuntimePostgres(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("agentos temporal runtime postgres: %w", err)
	}

	return temporalrepo.NewRunAttemptRepo(pg), func() error {
		pg.Close()

		return nil
	}, nil
}

func runtimeRunCommandStoreFromPostgres(cfg *RuntimeConfig) (store agentosruntime.RunCommandStore, cleanup func() error, err error) {
	if cfg.PostgresURL == "" {
		return nil, nil, ErrRuntimePostgresURLRequired
	}

	pg, err := newRuntimePostgres(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("agentos temporal runtime postgres: %w", err)
	}

	return temporalrepo.NewRunCommandRepo(pg), func() error {
		pg.Close()

		return nil
	}, nil
}

func runtimeRunDispatchOutboxFromPostgres(cfg *RuntimeConfig) (outbox agentosruntime.RunDispatchOutbox, cleanup func() error, err error) {
	if cfg.PostgresURL == "" {
		return nil, nil, ErrRuntimePostgresURLRequired
	}

	pg, err := newRuntimePostgres(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("agentos temporal runtime postgres: %w", err)
	}

	return temporalrepo.NewRunDispatchOutboxRepo(pg), func() error {
		pg.Close()

		return nil
	}, nil
}

// NewRuntime creates the default Temporal implementation of agentos.Runtime.
// The ctx argument is retained for API compatibility; runtime setup dials
// Temporal without a caller context.
func NewRuntime(_ context.Context, cfg *RuntimeConfig, options ...RuntimeOption) (agentos.Runtime, error) {
	if cfg == nil {
		return nil, errRuntimeConfigRequired
	}

	fwTemporal := temporalConfig(cfg)
	if err := fwTemporal.TaskQueues.Validate(); err != nil {
		return nil, err
	}

	c, err := client.Dial(client.Options{
		HostPort:  fwTemporal.Address,
		Namespace: fwTemporal.Namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("agentos temporal runtime client: %w", err)
	}

	r := &runtime{
		temporalClient: c,
		closeTemporal:  true,
	}

	subscriber := cfg.Subscriber

	buildOpts := buildRuntimeOptions(options)

	runtimeOpts, err := r.runtimeOptionsWithDefaultRunBackendIndex(cfg, &buildOpts)
	if err != nil {
		return nil, errors.Join(err, r.Close())
	}

	if err := r.configureRouter(c, cfg, runtimeOpts, subscriber); err != nil {
		return nil, errors.Join(err, r.Close())
	}

	return r, nil
}

// NewRuntimeWithClient adapts an existing Temporal client to agentos.Runtime.
// Hosts that already own worker/client lifecycle can use this without opening
// another Temporal connection.
func NewRuntimeWithClient(_ context.Context, cfg *RuntimeConfig, c client.Client, options ...RuntimeOption) (agentos.Runtime, error) {
	if cfg == nil {
		return nil, errRuntimeConfigRequired
	}

	if c == nil {
		return nil, errRuntimeNilTemporalClient
	}

	fwTemporal := temporalConfig(cfg)
	if err := fwTemporal.TaskQueues.Validate(); err != nil {
		return nil, err
	}

	r := &runtime{
		temporalClient: c,
	}

	subscriber := cfg.Subscriber

	buildOpts := buildRuntimeOptions(options)

	runtimeOpts, err := r.runtimeOptionsWithDefaultRunBackendIndex(cfg, &buildOpts)
	if err != nil {
		return nil, errors.Join(err, r.Close())
	}

	if err := r.configureRouter(c, cfg, runtimeOpts, subscriber); err != nil {
		return nil, errors.Join(err, r.Close())
	}

	return r, nil
}

func (r *runtime) Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	if r == nil || r.router == nil {
		return agentos.RunStatus{}, errRuntimeNotConfigured
	}

	return r.router.Start(ctx, spec)
}

func (r *runtime) StartPlanNode(ctx context.Context, planID, nodeID string, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	if r == nil || r.router == nil {
		return agentos.RunStatus{}, errRuntimeNotConfigured
	}

	return r.router.StartPlanNode(ctx, planID, nodeID, spec)
}

func (r *runtime) Signal(ctx context.Context, ref agentos.RunRef, signal *agentoscore.Signal) error {
	if r == nil || r.router == nil {
		return errRuntimeNotConfigured
	}

	return r.router.Signal(ctx, ref, signal)
}

func (r *runtime) Status(ctx context.Context, ref agentos.RunRef) (agentos.RunStatus, error) {
	if r == nil || r.router == nil {
		return agentos.RunStatus{}, errRuntimeNotConfigured
	}

	return r.router.Status(ctx, ref)
}

func (r *runtime) GetRunAttempts(ctx context.Context, ref agentos.RunRef) ([]agentos.RunAttempt, error) {
	if r == nil || r.router == nil {
		return nil, errRuntimeNotConfigured
	}

	return r.router.GetRunAttempts(ctx, ref)
}

func (r *runtime) Control(ctx context.Context, ref agentos.RunRef, control *agentoscore.ControlRequest) (*agentos.RunCommand, error) {
	if r == nil || r.router == nil {
		return nil, errRuntimeNotConfigured
	}

	return r.router.Control(ctx, ref, control)
}

func (r *runtime) GetRunCommands(ctx context.Context, ref agentos.RunRef) ([]agentos.RunCommand, error) {
	if r == nil || r.router == nil {
		return nil, errRuntimeNotConfigured
	}

	return r.router.GetRunCommands(ctx, ref)
}

func (r *runtime) Subscribe(ctx context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	if r == nil || r.router == nil {
		return nil, errRuntimeNotConfigured
	}

	return r.router.Subscribe(ctx, scope)
}

func (r *runtime) configureRouter(temporalClient client.Client, cfg *RuntimeConfig, opts *runtimeOptions, subscriber agentosstream.Subscriber) error {
	registry := agentosruntime.NewRegistry()
	rawRegistry := agentosruntime.NewRegistry()
	r.backends = registry
	r.rawBackends = rawRegistry

	supervisor, err := NewSupervisorClient(temporalClient, temporalConfig(cfg).TaskQueues.ProcessControl)
	if err != nil {
		return err
	}

	backends := supervisedRegistrar{raw: rawRegistry, supervised: registry, supervisor: supervisor}
	agentosSubscriber := newAgentOSSubscriber(subscriber)

	lifecycle := streamadapter.NewRunLifecycle(cfg.Publisher, cfg.Logger)
	if cfg.Facts != nil {
		lifecycle = lifecycle.WithFacts(cfg.Facts)
	}

	closers, err := registerAllBackends(&backendProviderDeps{
		temporalClient: temporalClient,
		subscriber:     agentosSubscriber,
		lifecycle:      lifecycle,
		cfg:            cfg,
		backends:       backends,
	}, defaultBackendProviders())
	if err != nil {
		return err
	}

	r.closers = append(r.closers, closers...)

	if err := requireRunStores(opts); err != nil {
		return err
	}

	router, err := agentosruntime.NewRouter(registry, opts.runBackendIndex, opts.runAttempts, opts.runCommands, opts.runDispatches)
	if err != nil {
		return err
	}

	if err := r.startDispatchRelay(router, opts); err != nil {
		return err
	}

	if opts.backendSelector != nil {
		router.WithBackendSelector(opts.backendSelector)
	}

	r.router = router

	return nil
}

// requireRunStores refuses router construction without the durable records:
// the dispatch and command protocols are not optional layers a router can
// run without, so their absence is a configuration error, not a degraded
// mode.
func requireRunStores(opts *runtimeOptions) error {
	switch {
	case opts.runBackendIndex == nil:
		return errRuntimeRunBackendIndexRequired
	case opts.runAttempts == nil:
		return errRuntimeRunAttemptsRequired
	case opts.runCommands == nil:
		return errRuntimeRunCommandsRequired
	case opts.runDispatches == nil:
		return errRuntimeRunDispatchesRequired
	}

	return nil
}

// supervisedRegistrar registers each backend twice: undecorated for the run
// supervisor activities, and wrapped for the router. Backends whose runs are
// already Temporal workflows (native, temporal_external) keep the same value in
// both views — their control path is Temporal primitives already.
type supervisedRegistrar struct {
	raw        *agentosruntime.Registry
	supervised *agentosruntime.Registry
	supervisor RunSupervisor
}

// registerPlain registers one backend in both views unchanged: its control path
// is already served by Temporal primitives.
func (r supervisedRegistrar) registerPlain(ref agentos.BackendRef, backend agentosruntime.AgentBackend) error {
	if err := r.raw.Register(ref, backend); err != nil {
		return err
	}

	return r.supervised.Register(ref, backend)
}

func (r supervisedRegistrar) register(ref agentos.BackendRef, backend agentosruntime.AgentBackend) error {
	if err := r.raw.Register(ref, backend); err != nil {
		return err
	}

	if r.supervisor == nil {
		return r.supervised.Register(ref, backend)
	}

	wrapped, err := NewSupervisedBackend(ref, backend, r.supervisor)
	if err != nil {
		return err
	}

	return r.supervised.Register(ref, wrapped)
}

func (r *runtime) runtimeOptionsWithDefaultRunBackendIndex(cfg *RuntimeConfig, opts *runtimeOptions) (*runtimeOptions, error) {
	if opts.runBackendIndex == nil {
		index, closeFn, err := opts.runBackendIndexFactory(cfg)
		if err != nil {
			return nil, err
		}

		if index != nil {
			opts.runBackendIndex = index

			r.addCloser(closeFn)
		}
	}

	if err := r.fillDefaultRunStores(cfg, opts); err != nil {
		return nil, err
	}

	return opts, nil
}

// fillDefaultRunStores builds the Postgres-backed attempt and command
// stores when no explicit ones were provided, mirroring the run backend
// index default. An explicitly provided nil (no store) is a configuration
// error caught at router construction, not something this default papers
// over.
func (r *runtime) fillDefaultRunStores(cfg *RuntimeConfig, opts *runtimeOptions) error {
	// A hand-built runtimeOptions may carry no factory at all (tests, and
	// callers assembling options field by field): leave the store as given.
	// NewRuntime's buildRuntimeOptions always installs the factories, so the
	// default path is the only one this guard affects.
	if opts.runAttempts == nil && opts.runAttemptsFactory != nil {
		if err := fillDefaultStore(cfg, opts.runAttemptsFactory, func(store agentosruntime.RunAttemptStore) {
			opts.runAttempts = store
		}, r.addCloser); err != nil {
			return err
		}
	}

	if opts.runCommands == nil && opts.runCommandsFactory != nil {
		if err := fillDefaultStore(cfg, opts.runCommandsFactory, func(store agentosruntime.RunCommandStore) {
			opts.runCommands = store
		}, r.addCloser); err != nil {
			return err
		}
	}

	if opts.runDispatches == nil && opts.runDispatchesFactory != nil {
		if err := fillDefaultStore(cfg, opts.runDispatchesFactory, func(outbox agentosruntime.RunDispatchOutbox) {
			opts.runDispatches = outbox
		}, r.addCloser); err != nil {
			return err
		}
	}

	return nil
}

// fillDefaultStore is the one default-build shape both stores share: build,
// keep, and register the cleanup the runtime owes on shutdown.
func fillDefaultStore[T any](
	cfg *RuntimeConfig,
	factory func(*RuntimeConfig) (T, func() error, error),
	keep func(T),
	addCloser func(func() error),
) error {
	store, closeFn, err := factory(cfg)
	if err != nil {
		return err
	}

	// A factory may answer "nothing to build" with an untyped nil in its
	// interface position; compared through any() because T is unconstrained.
	if any(store) == nil {
		return nil
	}

	keep(store)

	addCloser(closeFn)

	return nil
}

// addCloser registers a cleanup the runtime owes on shutdown; nil is a
// factory that opened nothing.
// startDispatchRelay runs the outbox relay for the lifetime of the runtime:
// accepted runs whose dispatch never settled are re-driven without the
// caller's help. The relay is the control plane's own loop — not an opt-in —
// because an acceptance the platform does not finish is a broken promise.
func (r *runtime) startDispatchRelay(router *agentosruntime.Router, opts *runtimeOptions) error {
	relay, err := agentosruntime.NewRunDispatchRelay(router, opts.runDispatches)
	if err != nil {
		return fmt.Errorf("agentos temporal runtime - dispatch relay: %w", err)
	}

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan struct{})

	go func() {
		defer close(done)

		relay.Run(ctx)
	}()

	r.addCloser(func() error {
		cancel()

		<-done

		return nil
	})

	return nil
}

func (r *runtime) addCloser(closeFn func() error) {
	if closeFn != nil {
		r.closers = append(r.closers, closeFn)
	}
}

func buildRuntimeOptions(options []RuntimeOption) runtimeOptions {
	opts := runtimeOptions{
		runBackendIndexFactory: runtimeRunBackendIndexFromPostgres,
		runAttemptsFactory:     runtimeRunAttemptStoreFromPostgres,
		runCommandsFactory:     runtimeRunCommandStoreFromPostgres,
		runDispatchesFactory:   runtimeRunDispatchOutboxFromPostgres,
	}

	for _, option := range options {
		if option != nil {
			option(&opts)
		}
	}

	return opts
}

func (r *runtime) Close() error {
	var errs []error

	if r.closeTemporal && r.temporalClient != nil {
		r.temporalClient.Close()
	}

	for _, closeFn := range r.closers {
		errs = append(errs, closeFn())
	}

	return errors.Join(errs...)
}
