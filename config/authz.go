package config

import (
	"time"

	"github.com/TekkenSteve/GoAgent/internal/authz"
)

// AuthorizerConfig maps the Authz environment settings onto authz.Config so
// startup validation and runtime construction share one set of rules.
func (a *Authz) AuthorizerConfig() authz.Config {
	return authz.Config{
		Engine: a.Engine,
		OpenFGA: authz.OpenFGAConfig{
			APIURL:   a.OpenFGAAPIURL,
			StoreID:  a.OpenFGAStoreID,
			ModelID:  a.OpenFGAModelID,
			APIToken: a.OpenFGAAPIToken,
			Timeout:  time.Duration(a.OpenFGATimeoutSeconds) * time.Second,
		},
	}
}

// Validate reports whether the authorization engine configuration is valid.
func (a *Authz) Validate() error {
	authzConfig := a.AuthorizerConfig()

	return authzConfig.Validate()
}
