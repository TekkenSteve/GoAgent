package app

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosplatform "github.com/TekkenSteve/GoAgent/agentos/platform"
	"github.com/TekkenSteve/GoAgent/config"
	"github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	"github.com/TekkenSteve/GoAgent/internal/authn"
	"github.com/TekkenSteve/GoAgent/internal/authz"
	"github.com/TekkenSteve/GoAgent/internal/controller/restapi"
	restapiv1 "github.com/TekkenSteve/GoAgent/internal/controller/restapi/v1"
	agentfwruntime "github.com/TekkenSteve/GoAgent/internal/temporal/runtime"
	"github.com/TekkenSteve/GoAgent/internal/usecase/eventing"
	mcppkg "github.com/TekkenSteve/GoAgent/internal/usecase/mcp"
	skillpkg "github.com/TekkenSteve/GoAgent/internal/usecase/skill"
	templatepkg "github.com/TekkenSteve/GoAgent/internal/usecase/template"
	"github.com/TekkenSteve/GoAgent/pkg/httpserver"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

type httpServerDeps struct {
	cfg             *config.Config
	logger          *logger.Logger
	cancelWorkflow  restapiv1.CancelWorkflowFn
	signalWorkflow  restapiv1.SignalWorkflowFn
	templateUC      *templatepkg.UseCase
	eventIngest     *eventing.Service
	agentOSRuntime  agentos.Runtime
	planRuntime     agentos.PlanRuntime
	platformRuntime agentosplatform.Runtime
	temporalRuntime *agentfwruntime.TemporalRuntime
	runEventReader  restapiv1.RunEventReader
	usageFacts      restapiv1.UsageFactService
	mcpProfileStore mcppkg.ProfileStore
	skillHubStore   skillpkg.Store
}

// initAuth builds the HTTP surface's authentication and authorization
// components. config.NewConfig has already refused a configuration without a
// usable key source; this step materializes it, and surfaces a key-source
// failure (an unreachable JWK Set, say) as a startup error rather than a 500 in
// production. The tenant authorizer is the built-in account-boundary decision;
// a deployment with a policy engine replaces it here without touching callers.
func initAuth(ctx context.Context, cfg *config.Config) (restapi.AuthDeps, error) {
	verifierConfig := cfg.Auth.VerifierConfig()

	verifier, err := authn.New(ctx, &verifierConfig)
	if err != nil {
		return restapi.AuthDeps{}, err
	}

	authzConfig := cfg.Authz.AuthorizerConfig()

	authorizer, err := authz.NewAuthorizer(&authzConfig)
	if err != nil {
		return restapi.AuthDeps{}, err
	}

	return restapi.AuthDeps{
		Verifier:    verifier,
		Authorizer:  authorizer,
		PublicPaths: cfg.Auth.ResolvedPublicPaths(),
	}, nil
}

func runHTTPServer(deps *httpServerDeps) {
	// Authentication is built here, before the server starts: nothing can serve
	// a request until this returns, and a deployment that cannot authenticate
	// must not start at all.
	authDeps, err := initAuth(context.Background(), deps.cfg)
	if err != nil {
		deps.logger.Fatal(fmt.Errorf("app - runHTTPServer - initAuth: %w", err))
	}

	routeOpts := buildV1RouteOptions(deps, authDeps)

	httpServer := httpserver.New(deps.logger, httpserver.Port(deps.cfg.HTTP.Port), httpserver.Prefork(deps.cfg.HTTP.UsePreforkMode))
	restapi.NewRouter(httpServer.App, deps.cfg, deps.logger,
		deps.cancelWorkflow, deps.signalWorkflow, deps.templateUC, deps.eventIngest,
		deps.agentOSRuntime, deps.planRuntime, deps.platformRuntime, deps.runEventReader, authDeps,
		routeOpts...)
	httpServer.Start()

	interrupt := make(chan os.Signal, 1)
	signal.Notify(interrupt, os.Interrupt, syscall.SIGTERM)

	select {
	case s := <-interrupt:
		deps.logger.Info("app - Run - signal: %s", s.String())
	case err := <-httpServer.Notify():
		deps.logger.Error(fmt.Errorf("app - Run - httpServer.Notify: %w", err))
	}

	if err := httpServer.Shutdown(); err != nil {
		deps.logger.Error(fmt.Errorf("app - Run - httpServer.Shutdown: %w", err))
	}

	if deps.temporalRuntime != nil {
		agentfwruntime.StopWorker(deps.temporalRuntime)
	}
}

type skillBlobAdapter struct {
	blobs artifact.BlobStore
}

func (a skillBlobAdapter) Put(ctx context.Context, key string, payload []byte) (skillpkg.BlobObject, error) {
	obj, err := a.blobs.Put(ctx, key, payload)
	if err != nil {
		return skillpkg.BlobObject{}, err
	}

	return skillpkg.BlobObject{URI: obj.URI, SizeBytes: obj.SizeBytes, Digest: obj.Digest}, nil
}

func (a skillBlobAdapter) Get(ctx context.Context, uri string) ([]byte, error) {
	return a.blobs.Get(ctx, uri)
}

func buildV1RouteOptions(deps *httpServerDeps, authDeps restapi.AuthDeps) []restapiv1.RouteOption {
	routeOpts := []restapiv1.RouteOption{
		restapiv1.WithUsageFacts(deps.usageFacts),
	}

	var relationStore authz.RelationStore
	if fga, ok := authDeps.Authorizer.(*authz.OpenFGAAuthorizer); ok {
		relationStore = fga.Client()
	}

	if deps.mcpProfileStore != nil {
		mcpOpts := []mcppkg.Option{mcppkg.WithAuthorizer(authDeps.Authorizer)}
		if relationStore != nil {
			mcpOpts = append(mcpOpts, mcppkg.WithRelationStore(relationStore))
		}

		if deps.platformRuntime != nil {
			mcpOpts = append(mcpOpts, mcppkg.WithGovernance(deps.platformRuntime))
		}

		routeOpts = append(routeOpts, restapiv1.WithMCPProfiles(mcppkg.NewService(deps.mcpProfileStore, mcpOpts...)))
	}

	if opt := buildSkillHubRouteOption(deps, authDeps.Authorizer, relationStore); opt != nil {
		routeOpts = append(routeOpts, opt)
	}

	return routeOpts
}

func buildSkillHubRouteOption(deps *httpServerDeps, authorizer agentoscore.Authorizer, relationStore authz.RelationStore) restapiv1.RouteOption {
	if deps.skillHubStore == nil {
		return nil
	}

	blobs, err := newBackboneBlobStore(deps.cfg)
	if err != nil {
		deps.logger.Warn("app - skill hub disabled: artifact blob store unavailable: %v", err)

		return nil
	}

	skillOpts := []skillpkg.Option{skillpkg.WithAuthorizer(authorizer)}
	if relationStore != nil {
		skillOpts = append(skillOpts, skillpkg.WithRelationStore(relationStore))
	}

	return restapiv1.WithSkillHub(skillpkg.NewService(deps.skillHubStore, skillBlobAdapter{blobs: blobs}, skillOpts...))
}
