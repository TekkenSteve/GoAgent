package authz

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

const (
	// EngineTenant selects the built-in zero-dependency account-boundary authorizer.
	EngineTenant = "tenant"
	// EngineOpenFGA selects the OpenFGA ReBAC authorization engine.
	EngineOpenFGA = "openfga"

	_defaultOpenFGATimeout = 3 * time.Second
)

var (
	// ErrInvalidAuthzConfig reports an invalid or incomplete authorization configuration.
	ErrInvalidAuthzConfig = errors.New("invalid authorization config")
	// ErrAuthorizationEngineUnavailable reports a transport, timeout, or upstream
	// protocol failure when reaching the external policy engine. Callers fail closed.
	ErrAuthorizationEngineUnavailable = errors.New("authorization engine unavailable")
)

// Config selects and configures the authorization implementation.
type Config struct {
	Engine  string
	OpenFGA OpenFGAConfig
}

// OpenFGAConfig configures the HTTP client that speaks to an OpenFGA server.
type OpenFGAConfig struct {
	APIURL     string
	StoreID    string
	ModelID    string
	APIToken   string
	Timeout    time.Duration
	HTTPClient *http.Client
}

// NormalizedEngine returns the canonical lowercase engine name, defaulting empty to EngineTenant.
func (c *Config) NormalizedEngine() string {
	if c == nil {
		return EngineTenant
	}

	engine := strings.ToLower(strings.TrimSpace(c.Engine))
	if engine == "" {
		return EngineTenant
	}

	return engine
}

// Validate reports whether the authorization configuration is complete and consistent.
func (c *Config) Validate() error {
	if c == nil {
		return nil
	}

	switch c.NormalizedEngine() {
	case EngineTenant:
		return nil
	case EngineOpenFGA:
		return c.OpenFGA.Validate()
	default:
		return fmt.Errorf("%w: unsupported engine %q (expected %q or %q)", ErrInvalidAuthzConfig, c.Engine, EngineTenant, EngineOpenFGA)
	}
}

// Validate checks that the OpenFGA endpoint, store identifier, and timeout are usable.
func (c *OpenFGAConfig) Validate() error {
	if c == nil {
		return fmt.Errorf("%w: openfga config is required", ErrInvalidAuthzConfig)
	}

	rawURL := strings.TrimSpace(c.APIURL)
	if rawURL == "" {
		return fmt.Errorf("%w: openfga api url is required", ErrInvalidAuthzConfig)
	}

	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return fmt.Errorf("%w: openfga api url %q must be a valid http or https URL", ErrInvalidAuthzConfig, rawURL)
	}

	if strings.TrimSpace(c.StoreID) == "" {
		return fmt.Errorf("%w: openfga store id is required", ErrInvalidAuthzConfig)
	}

	if c.Timeout < 0 {
		return fmt.Errorf("%w: openfga timeout must not be negative", ErrInvalidAuthzConfig)
	}

	return nil
}

// ResolvedTimeout returns the configured timeout or the default fail-closed bound.
func (c *OpenFGAConfig) ResolvedTimeout() time.Duration {
	if c != nil && c.Timeout > 0 {
		return c.Timeout
	}

	return _defaultOpenFGATimeout
}

// NewAuthorizer constructs the configured agentoscore.Authorizer implementation.
func NewAuthorizer(cfg *Config) (agentoscore.Authorizer, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	switch cfg.NormalizedEngine() {
	case EngineTenant:
		return TenantAuthorizer{}, nil
	case EngineOpenFGA:
		return NewOpenFGAAuthorizer(&cfg.OpenFGA)
	default:
		return nil, fmt.Errorf("%w: unsupported engine %q", ErrInvalidAuthzConfig, cfg.Engine)
	}
}
