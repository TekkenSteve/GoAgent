package config

import (
	"errors"
	"testing"

	"github.com/TekkenSteve/GoAgent/internal/authz"
)

func TestAuthzValidate(t *testing.T) {
	t.Parallel()

	t.Run("default tenant engine is valid", func(t *testing.T) {
		t.Parallel()

		cfg := Authz{Engine: "tenant", OpenFGATimeoutSeconds: 3}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
	})

	t.Run("openfga engine requires url and store id", func(t *testing.T) {
		t.Parallel()

		cfg := Authz{Engine: "openfga", OpenFGAAPIURL: "http://127.0.0.1:8085"}
		if err := cfg.Validate(); !errors.Is(err, authz.ErrInvalidAuthzConfig) {
			t.Fatalf("Validate error = %v, want ErrInvalidAuthzConfig", err)
		}
	})

	t.Run("complete openfga engine is valid", func(t *testing.T) {
		t.Parallel()

		cfg := Authz{
			Engine:                "openfga",
			OpenFGAAPIURL:         "http://127.0.0.1:8085",
			OpenFGAStoreID:        "01JTESTSTORE",
			OpenFGAModelID:        "01JTESTMODEL",
			OpenFGATimeoutSeconds: 5,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
	})
}
