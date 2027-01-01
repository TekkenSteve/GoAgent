package temporal

import (
	"errors"

	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/agentprotocolbackend"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/dshbackend"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/grpcbackend"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/httpbackend"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/temporalexternal"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
	"go.temporal.io/sdk/client"
)

// backendProviderDeps bundles the control-plane dependencies every backend
// provider may read when registering its configured backends into the router.
type backendProviderDeps struct {
	temporalClient client.Client
	subscriber     *agentOSSubscriber
	lifecycle      agentosruntime.LifecyclePublisher
	cfg            *RuntimeConfig
	backends       supervisedRegistrar
}

// backendProvider registers one family of AgentOS external backends
// (temporal_external, http, grpc, dsh) and returns any shutdown closers.
type backendProvider interface {
	Register(deps *backendProviderDeps) ([]func() error, error)
}

func defaultBackendProviders() []backendProvider {
	return []backendProvider{
		temporalExternalBackendProvider{},
		httpBackendProvider{},
		grpcBackendProvider{},
		dshBackendProvider{},
		agentProtocolBackendProvider{},
	}
}

// registerAllBackends invokes each provider in order. If any provider fails,
// every closer collected from earlier providers is invoked before returning so
// partial startup never leaks connections or subprocesses.
func registerAllBackends(deps *backendProviderDeps, providers []backendProvider) ([]func() error, error) {
	var closers []func() error

	for _, provider := range providers {
		added, err := provider.Register(deps)
		if err != nil {
			errs := make([]error, 0, 1+len(closers))
			errs = append(errs, err)

			for _, closeFn := range closers {
				if closeFn != nil {
					errs = append(errs, closeFn())
				}
			}

			return nil, errors.Join(errs...)
		}

		closers = append(closers, added...)
	}

	return closers, nil
}

type temporalExternalBackendProvider struct{}

func (temporalExternalBackendProvider) Register(deps *backendProviderDeps) ([]func() error, error) {
	for i := range deps.cfg.TemporalExternalBackends {
		internalConfig := temporalExternalConfig(&deps.cfg.TemporalExternalBackends[i])

		external, err := temporalexternal.NewBackend(
			temporalexternal.NewTemporalClient(deps.temporalClient),
			deps.subscriber,
			deps.lifecycle,
			&internalConfig,
		)
		if err != nil {
			return nil, err
		}

		if err := deps.backends.registerPlain(internalConfig.Ref(), external); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

type httpBackendProvider struct{}

func (httpBackendProvider) Register(deps *backendProviderDeps) ([]func() error, error) {
	for i := range deps.cfg.HTTPBackends {
		internalConfig := httpBackendConfig(&deps.cfg.HTTPBackends[i])

		httpBackend, err := httpbackend.NewBackend(nil, deps.subscriber, deps.lifecycle, internalConfig)
		if err != nil {
			return nil, err
		}

		if err := deps.backends.register(internalConfig.Ref(), httpBackend); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

type grpcBackendProvider struct{}

func (grpcBackendProvider) Register(deps *backendProviderDeps) ([]func() error, error) {
	var closers []func() error

	for i := range deps.cfg.GRPCBackends {
		internalConfig := grpcBackendConfig(&deps.cfg.GRPCBackends[i])

		grpcBackend, err := grpcbackend.NewBackend(deps.subscriber, deps.lifecycle, &internalConfig)
		if err != nil {
			return nil, closeAllOnError(err, closers)
		}

		if err := deps.backends.register(internalConfig.Ref(), grpcBackend); err != nil {
			return nil, closeAllOnError(err, append(closers, grpcBackend.Close))
		}

		closers = append(closers, grpcBackend.Close)
	}

	return closers, nil
}

type dshBackendProvider struct{}

// Register wires configured DeepSeek Harness SDK backends into the registry.
// Each DSH backend publishes its run stream directly onto the data-plane bus
// and closes its shared SDK subprocess on runtime shutdown.
func (dshBackendProvider) Register(deps *backendProviderDeps) ([]func() error, error) {
	var closers []func() error

	for i := range deps.cfg.DSHBackends {
		internalConfig := dshBackendConfig(&deps.cfg.DSHBackends[i])

		dshBackend, err := dshbackend.NewBackend(
			deps.subscriber,
			deps.cfg.Publisher,
			deps.cfg.Facts,
			deps.cfg.Logger,
			&internalConfig,
		)
		if err != nil {
			return nil, closeAllOnError(err, closers)
		}

		if err := deps.backends.register(internalConfig.Ref(), dshBackend); err != nil {
			return nil, closeAllOnError(err, append(closers, dshBackend.Close))
		}

		closers = append(closers, dshBackend.Close)
	}

	return closers, nil
}

type agentProtocolBackendProvider struct{}

func (agentProtocolBackendProvider) Register(deps *backendProviderDeps) ([]func() error, error) {
	for i := range deps.cfg.AgentProtocolBackends {
		internalConfig := agentProtocolBackendConfig(&deps.cfg.AgentProtocolBackends[i])

		apBackend, err := agentprotocolbackend.NewBackend(
			nil,
			deps.subscriber,
			deps.cfg.Publisher,
			deps.cfg.Facts,
			deps.cfg.Logger,
			&internalConfig,
		)
		if err != nil {
			return nil, err
		}

		if err := deps.backends.register(internalConfig.Ref(), apBackend); err != nil {
			return nil, err
		}
	}

	return nil, nil
}

func agentProtocolBackendConfig(cfg *AgentProtocolBackendConfig) agentprotocolbackend.Config {
	return agentprotocolbackend.Config{
		Name:                 cfg.Name,
		Endpoint:             cfg.Endpoint,
		DefaultAssistantID:   cfg.DefaultAssistantID,
		AssistantIDMap:       cfg.AssistantIDMap,
		UserHeader:           cfg.UserHeader,
		Headers:              cfg.Headers,
		StreamResumeAttempts: cfg.StreamResumeAttempts,
	}
}

func closeAllOnError(err error, closers []func() error) error {
	errs := make([]error, 0, 1+len(closers))
	errs = append(errs, err)

	for _, closeFn := range closers {
		if closeFn != nil {
			errs = append(errs, closeFn())
		}
	}

	return errors.Join(errs...)
}

func dshBackendConfig(cfg *DSHBackendConfig) dshbackend.Config {
	return dshbackend.Config{
		Name:       cfg.Name,
		Command:    cfg.Command,
		Profile:    cfg.Profile,
		Args:       cfg.Args,
		Env:        cfg.Env,
		WorkingDir: cfg.WorkingDir,
	}
}

func httpBackendConfig(cfg *HTTPBackendConfig) httpbackend.Config {
	return httpbackend.Config{
		Name:     cfg.Name,
		Endpoint: cfg.Endpoint,
		Headers:  cfg.Headers,
	}
}

func grpcBackendConfig(cfg *GRPCBackendConfig) grpcbackend.Config {
	return grpcbackend.Config{
		Name:      cfg.Name,
		Target:    cfg.Target,
		Authority: cfg.Authority,
		Insecure:  cfg.Insecure,
		Service:   cfg.Service,
		Methods: grpcbackend.MethodNames{
			Start:   cfg.Methods.Start,
			Signal:  cfg.Methods.Signal,
			Control: cfg.Methods.Control,
			Status:  cfg.Methods.Status,
		},
	}
}

func temporalExternalConfig(cfg *ExternalBackendConfig) temporalexternal.Config {
	return temporalexternal.Config{
		Name:         cfg.Name,
		TaskQueue:    cfg.TaskQueue,
		WorkflowType: cfg.WorkflowType,
		QueryType:    cfg.QueryType,
		Signals: temporalexternal.SignalNames{
			Pause:    cfg.Signals.Pause,
			Resume:   cfg.Signals.Resume,
			Cancel:   cfg.Signals.Cancel,
			Defaults: cfg.Signals.Defaults,
		},
	}
}
