// Package app configures and runs the GoAgent control-plane application.
package app

import (
	"context"
	"fmt"

	"github.com/TekkenSteve/GoAgent/config"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

// Run wires infrastructure, Temporal control-plane workers, background loops,
// and the HTTP API, then blocks until a termination signal is received.
func Run(cfg *config.Config) {
	l := logger.New(cfg.Log.Level)
	ctx := context.Background()

	shutdownTracing, err := initTracing(ctx, cfg)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - tracing.New: %w", err))
	}

	defer shutdownWithLog(ctx, l, shutdownTracing)

	infra := initInfrastructure(cfg, l)
	defer infra.Close(l)

	// Drain domain outboxes into the event log; registered ahead of the Temporal
	// components so shutdown stops producers, then the drainer, then the pools.
	defer startAppEventBackbone(ctx, l, cfg, infra.pg)()

	tc := initTemporalComponents(l, cfg, infra)
	if tc != nil {
		defer tc.Stop(l)
	}

	// Bridge friend-cell facts into Temporal. Registered after tc.Stop so
	// shutdown stops consuming before the client it calls goes away.
	defer startAppIngressForComponents(ctx, l, cfg, tc)()

	// Expire governed-action approvals whose deadline passed. Registered
	// after the platform runtimes it reads from, so shutdown stops the sweep
	// before the Temporal components it depends on go away.
	defer startAgentOSApprovalExpirySweepForComponents(ctx, l, tc)()

	logActiveRuntime(l, tc)

	runHTTPServer(buildHTTPServerDeps(cfg, l, infra, tc))
}

func logActiveRuntime(l *logger.Logger, tc *temporalComponents) {
	if tc != nil && tc.runtime != nil {
		l.Info("app - Run - runtime: temporal control plane")

		return
	}

	l.Warn("app - Run - temporal control plane runtime not initialized")
}

func buildHTTPServerDeps(cfg *config.Config, l *logger.Logger, infra *appInfrastructure, tc *temporalComponents) *httpServerDeps {
	deps := &httpServerDeps{
		cfg:            cfg,
		logger:         l,
		templateUC:     infra.templateUC,
		eventIngest:    infra.eventIngest,
		runEventReader: temporalrepo.NewAgentOSRunEventRepo(infra.pg),
	}

	if tc != nil {
		deps.temporalRuntime = tc.runtime
		deps.agentOSRuntime = tc.agentOSRuntime
		deps.planRuntime = tc.planRuntime
		deps.platformRuntime = tc.platformRuntime
		deps.cancelWorkflow = tc.cancelWorkflow
		deps.signalWorkflow = tc.signalWorkflow
	}

	return deps
}
