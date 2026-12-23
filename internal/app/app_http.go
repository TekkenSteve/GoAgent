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
	goredis "github.com/TekkenSteve/GoAgent/internal/pkg/redis"
	agentfwruntime "github.com/TekkenSteve/GoAgent/internal/temporal/runtime"
	channelpkg "github.com/TekkenSteve/GoAgent/internal/usecase/channel"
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
	rdb             *goredis.Redis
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
	channelStore    channelpkg.Store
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

	mcpSvc := buildMCPService(deps, authDeps.Authorizer, relationStore)
	if mcpSvc != nil {
		routeOpts = append(routeOpts, restapiv1.WithMCPProfiles(mcpSvc))
	}

	skillSvc := buildSkillHubService(deps, authDeps.Authorizer, relationStore)
	if skillSvc != nil {
		routeOpts = append(routeOpts, restapiv1.WithSkillHub(skillSvc))
	}

	if channelSvc := buildChannelService(deps, authDeps.Authorizer, relationStore, mcpSvc, skillSvc); channelSvc != nil {
		routeOpts = append(routeOpts, restapiv1.WithChannels(channelSvc))
	}

	return routeOpts
}

func buildMCPService(deps *httpServerDeps, authorizer agentoscore.Authorizer, relationStore authz.RelationStore) *mcppkg.Service {
	if deps.mcpProfileStore == nil {
		return nil
	}

	opts := []mcppkg.Option{mcppkg.WithAuthorizer(authorizer)}
	if relationStore != nil {
		opts = append(opts, mcppkg.WithRelationStore(relationStore))
	}

	if deps.platformRuntime != nil {
		opts = append(opts, mcppkg.WithGovernance(deps.platformRuntime))
	}

	return mcppkg.NewService(deps.mcpProfileStore, opts...)
}

func buildSkillHubService(deps *httpServerDeps, authorizer agentoscore.Authorizer, relationStore authz.RelationStore) *skillpkg.Service {
	if deps.skillHubStore == nil {
		return nil
	}

	blobs, err := newBackboneBlobStore(deps.cfg)
	if err != nil {
		deps.logger.Warn("app - skill hub disabled: artifact blob store unavailable: %v", err)

		return nil
	}

	opts := []skillpkg.Option{skillpkg.WithAuthorizer(authorizer)}
	if relationStore != nil {
		opts = append(opts, skillpkg.WithRelationStore(relationStore))
	}

	if keys, err := deps.cfg.AgentOS.SkillImportKeys(); err == nil && (len(keys.DecryptKey) > 0 || len(keys.VerifyPublicKey) > 0 || keys.RequireSignature) {
		opts = append(opts, skillpkg.WithImportKeys(keys.DecryptKey, keys.VerifyPublicKey, keys.RequireSignature))
	}

	return skillpkg.NewService(deps.skillHubStore, skillBlobAdapter{blobs: blobs}, opts...)
}

func buildChannelService(
	deps *httpServerDeps,
	authorizer agentoscore.Authorizer,
	relationStore authz.RelationStore,
	mcpSvc *mcppkg.Service,
	skillSvc *skillpkg.Service,
) *channelpkg.Service {
	if deps.channelStore == nil {
		return nil
	}

	opts := []channelpkg.Option{channelpkg.WithAuthorizer(authorizer)}
	if relationStore != nil {
		opts = append(opts, channelpkg.WithRelationStore(relationStore))
	}

	if deps.agentOSRuntime != nil {
		opts = append(opts, channelpkg.WithRunDispatcher(deps.agentOSRuntime))
	}

	if deps.platformRuntime != nil {
		opts = append(opts, channelpkg.WithApprovalResolver(deps.platformRuntime))
	}

	if mcpSvc != nil {
		opts = append(opts, channelpkg.WithMCPResolver(mcpSvc))
	}

	if skillSvc != nil {
		opts = append(opts, channelpkg.WithSkillResolver(skillSvc))
	}

	if deps.rdb != nil {
		opts = append(opts, channelpkg.WithRateLimiter(channelpkg.NewValkeyRateLimiter(deps.rdb)))
	}

	return channelpkg.NewService(deps.channelStore, opts...)
}
