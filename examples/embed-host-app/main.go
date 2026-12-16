// Command embed-host-app demonstrates embedding GoAgent directly inside a Go
// host product (such as a flashcard studio, AI SOC, or enterprise middle
// platform) using a dedicated Postgres schema via search_path and only the
// GoAgent database modules the host actually needs.
//
// Run against any Postgres + Temporal stack:
//
//	PG_URL="postgres://user@127.0.0.1:15432/db?sslmode=disable&search_path=host_embed" \
//	TEMPORAL_ADDRESS="127.0.0.1:17233" \
//	AGENT_ENDPOINT="http://127.0.0.1:18090" \
//	  go run ./examples/embed-host-app
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
	"github.com/TekkenSteve/GoAgent/migrations"
)

const _embedRunTimeout = 30 * time.Second

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), _embedRunTimeout)
	defer cancel()

	pgURL := envOrDefault("PG_URL", "postgres://user@127.0.0.1:15432/db?sslmode=disable&search_path=host_embed")
	temporalAddr := envOrDefault("TEMPORAL_ADDRESS", "127.0.0.1:17233")
	agentEndpoint := envOrDefault("AGENT_ENDPOINT", "http://127.0.0.1:18090")

	// Embed ONLY control + governance + rls (no conversation or metering tables
	// needed for this host), automatically migrating into the custom search_path.
	host, err := agentostemporal.OpenEmbeddedHost(
		ctx,
		pgURL,
		agentostemporal.WithEmbedModules(
			migrations.ModuleControl,
			migrations.ModuleGovernance,
			migrations.ModuleRLS,
		),
		agentostemporal.WithEmbedAutoMigrate(true),
		agentostemporal.WithEmbedTemporal(temporalAddr, "default"),
		agentostemporal.WithEmbedHTTPBackend(agentostemporal.HTTPBackendConfig{
			Name:     "external-agent",
			Endpoint: agentEndpoint,
		}),
	)
	if err != nil {
		return fmt.Errorf("OpenEmbeddedHost: %w", err)
	}
	defer func() {
		if closeErr := host.Close(); closeErr != nil {
			log.Printf("close embedded host: %v", closeErr)
		}
	}()

	runID := fmt.Sprintf("embedded-run-%d", time.Now().UnixMilli())

	status, err := host.Runs.Start(ctx, &agentos.RunSpec{
		RunID:          runID,
		AccountID:      "host-tenant-1",
		ProjectID:      "host-project-1",
		IdempotencyKey: runID + ":start",
		UserMessage:    "Analyze incoming alert and wait for operator approval.",
		Backend: agentos.BackendRef{
			Kind: agentos.BackendKindHTTP,
			Name: "external-agent",
		},
	})
	if err != nil {
		return fmt.Errorf("host.Runs.Start: %w", err)
	}

	log.Printf("embedded run dispatched: run_id=%s state=%s modules=%v", status.RunID, status.LifecycleState, host.Modules)

	return nil
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}

	return fallback
}
