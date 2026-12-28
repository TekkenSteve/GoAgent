package temporal

import (
	"errors"
	"testing"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

var errTestProviderBoom = errors.New("provider boom")

type failingBackendProvider struct {
	err error
}

func (p failingBackendProvider) Register(*backendProviderDeps) ([]func() error, error) {
	return nil, p.err
}

type closingBackendProvider struct {
	closed *bool
}

func (p closingBackendProvider) Register(*backendProviderDeps) ([]func() error, error) {
	return []func() error{
		func() error {
			*p.closed = true

			return nil
		},
	}, nil
}

func TestBackendProvidersRegistersConfiguredHTTPBackend(t *testing.T) {
	t.Parallel()

	raw := agentosruntime.NewRegistry()
	supervised := agentosruntime.NewRegistry()

	deps := &backendProviderDeps{
		cfg: &RuntimeConfig{
			ExternalBackendsConfig: ExternalBackendsConfig{
				HTTPBackends: []HTTPBackendConfig{
					{Name: "python-soc", Endpoint: "http://127.0.0.1:18090"},
				},
			},
		},
		backends: supervisedRegistrar{raw: raw, supervised: supervised},
	}

	if _, err := registerAllBackends(deps, defaultBackendProviders()); err != nil {
		t.Fatalf("registerAllBackends: %v", err)
	}

	httpRef := agentos.BackendRef{Kind: agentos.BackendKindHTTP, Name: "python-soc"}
	if _, err := supervised.Get(httpRef); err != nil {
		t.Fatalf("expected HTTP backend to be registered, got error: %v", err)
	}
}

func TestRegisterAllBackendsClosesEarlierProvidersOnFailure(t *testing.T) {
	t.Parallel()

	closed := false

	_, err := registerAllBackends(&backendProviderDeps{}, []backendProvider{
		closingBackendProvider{closed: &closed},
		failingBackendProvider{err: errTestProviderBoom},
	})
	if !errors.Is(err, errTestProviderBoom) {
		t.Fatalf("expected sentinel error, got %v", err)
	}

	if !closed {
		t.Fatal("expected closer from earlier provider to run on failure")
	}
}
