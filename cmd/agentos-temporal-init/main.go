// Command agentos-temporal-init idempotently bootstraps a Temporal cluster for
// GoAgent: namespace creation, canonical goagent.* search attributes, and the
// Nexus endpoint routing run operations to the AgentOS Nexus task queue.
//
// Usage:
//
//	TEMPORAL_ADDRESS=temporal:7233 agentos-temporal-init [--namespace=default] [--nexus-endpoint=agentos] [--nexus-task-queue=agentos-nexus]
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
)

const (
	_defaultMaxAttempts   = 30
	_defaultSleepSeconds  = 5
	_defaultTotalTimeout  = 5 * time.Minute
	_defaultNamespaceName = "default"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("agentos-temporal-init", flag.ContinueOnError)
	address := fs.String("address", envOr("TEMPORAL_ADDRESS", "temporal:7233"), "Temporal gRPC host:port")
	namespace := fs.String("namespace", envOr("TEMPORAL_NAMESPACE", _defaultNamespaceName), "Temporal namespace")
	nexusEndpoint := fs.String("nexus-endpoint", envOr("AGENTOS_NEXUS_ENDPOINT_NAME", ""), "AgentOS Nexus endpoint name")
	nexusQueue := fs.String("nexus-task-queue", envOr("AGENTOS_NEXUS_TASK_QUEUE", ""), "AgentOS Nexus target task queue")
	skipNexus := fs.Bool("skip-nexus", false, "skip Nexus endpoint registration")
	maxAttempts := fs.Int("max-attempts", envInt("TEMPORAL_HEALTH_CHECK_MAX_ATTEMPTS", _defaultMaxAttempts), "health-check retry attempts")
	sleepSeconds := fs.Int("sleep-seconds", envInt("TEMPORAL_HEALTH_CHECK_SLEEP_SECONDS", _defaultSleepSeconds), "seconds between health-check attempts")

	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), _defaultTotalTimeout)
	defer cancel()

	cfg := agentostemporal.BootstrapConfig{
		Address:           *address,
		Namespace:         *namespace,
		NexusEndpointName: *nexusEndpoint,
		NexusTaskQueue:    *nexusQueue,
		SkipNexus:         *skipNexus,
		MaxAttempts:       *maxAttempts,
		RetryInterval:     time.Duration(*sleepSeconds) * time.Second,
	}

	if err := agentostemporal.BootstrapTemporal(ctx, &cfg); err != nil {
		return fmt.Errorf("bootstrap temporal: %w", err)
	}

	log.Printf("AgentOS Temporal bootstrap complete (address=%s namespace=%s)", cfg.Address, cfg.Namespace)

	return nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}

	return fallback
}

func envInt(key string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}

	parsed, err := strconv.Atoi(raw)
	if err != nil || parsed <= 0 {
		return fallback
	}

	return parsed
}
