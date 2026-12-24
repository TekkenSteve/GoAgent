// Package app configures and runs the GoAgent control-plane application.
package app

import (
	"context"
	"fmt"
	"slices"

	"github.com/TekkenSteve/GoAgent/config"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	temporalrepo "github.com/TekkenSteve/GoAgent/internal/repo/persistent"
	billingpkg "github.com/TekkenSteve/GoAgent/internal/usecase/billing"
	"github.com/TekkenSteve/GoAgent/migrations"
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

	// Platform background loops legitimately span tenants (outbox drainers,
	// approval-expiry sweep, cross-town ingress) and run under system RLS mode.
	systemCtx := postgres.WithSystemTenant(ctx)

	// Drain domain outboxes into the event log; registered ahead of the Temporal
	// components so shutdown stops producers, then the drainer, then the pools.
	defer startAppEventBackbone(systemCtx, l, cfg, infra.pg)()

	tc := initTemporalComponents(l, cfg, infra)
	if tc != nil {
		defer tc.Stop(l)
	}

	// Expire governed-action approvals whose deadline passed. Registered
	// after the platform runtimes it reads from, so shutdown stops the sweep
	// before the Temporal components it depends on go away.
	defer startAgentOSApprovalExpirySweepForComponents(systemCtx, l, tc)()

	// Bridge friend-cell facts into Temporal. Registered after tc.Stop so
	// shutdown stops consuming before the client it calls goes away.
	defer startAppIngressForComponents(systemCtx, l, cfg, tc)()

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
		rdb:            infra.rdb,
		templateUC:     infra.templateUC,
		eventIngest:    infra.eventIngest,
		runEventReader: temporalrepo.NewAgentOSRunEventRepo(infra.pg),
	}

	if enabledModules, err := migrations.ParseModules(cfg.AgentOS.MigrationModules); err == nil {
		if slices.Contains(enabledModules, migrations.ModuleMetering) {
			deps.usageFacts = billingpkg.NewFactRecorder(temporalrepo.NewUsageFactRepo(infra.pg))
		}

		if slices.Contains(enabledModules, migrations.ModuleCatalog) {
			deps.mcpProfileStore = temporalrepo.NewMCPProfileRepo(infra.pg)
			deps.skillHubStore = temporalrepo.NewSkillHubRepo(infra.pg)
		}

		if slices.Contains(enabledModules, migrations.ModuleChannel) {
			deps.channelStore = temporalrepo.NewChannelRepo(infra.pg)
		}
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
