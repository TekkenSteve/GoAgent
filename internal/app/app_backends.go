package app

import (
	"fmt"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentostemporal "github.com/TekkenSteve/GoAgent/agentos/temporal"
	"github.com/TekkenSteve/GoAgent/config"
	artifactrepo "github.com/TekkenSteve/GoAgent/internal/adapter/artifact"
	agentosruntime "github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

func appArtifactBlobConfig(cfg *config.ArtifactStoreConfig) artifactrepo.Config {
	return artifactrepo.Config{
		Backend: artifactrepo.Backend(cfg.Backend),
		Local: artifactrepo.LocalConfig{
			Root: cfg.Local.Root,
		},
		S3: artifactrepo.S3Config{
			Bucket:          cfg.S3.Bucket,
			Region:          cfg.S3.Region,
			Endpoint:        cfg.S3.Endpoint,
			AccessKeyID:     cfg.S3.AccessKeyID,
			SecretAccessKey: cfg.S3.SecretAccessKey,
			SessionToken:    cfg.S3.SessionToken,
			ForcePathStyle:  cfg.S3.ForcePathStyle,
		},
	}
}

func appAgentOSArtifactStoreConfig(cfg *config.ArtifactStoreConfig) agentostemporal.ArtifactStoreConfig {
	return agentostemporal.ArtifactStoreConfig{
		Backend: agentostemporal.ArtifactStoreBackend(cfg.Backend),
		Local: agentostemporal.LocalArtifactStoreConfig{
			Root: cfg.Local.Root,
		},
		S3: agentostemporal.S3ArtifactStoreConfig{
			Bucket:          cfg.S3.Bucket,
			Region:          cfg.S3.Region,
			Endpoint:        cfg.S3.Endpoint,
			AccessKeyID:     cfg.S3.AccessKeyID,
			SecretAccessKey: cfg.S3.SecretAccessKey,
			SessionToken:    cfg.S3.SessionToken,
			ForcePathStyle:  cfg.S3.ForcePathStyle,
		},
	}
}

func httpBackends(l logger.Interface, cfg *config.Config) []agentostemporal.HTTPBackendConfig {
	backends, err := cfg.AgentFW.HTTPBackends()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - http backends: %w", err))
	}

	result := make([]agentostemporal.HTTPBackendConfig, 0, len(backends))
	for _, backend := range backends {
		result = append(result, agentostemporal.HTTPBackendConfig{
			Name:     backend.Name,
			Endpoint: backend.Endpoint,
			Headers:  backend.Headers,
		})
	}

	return result
}

func grpcBackends(l logger.Interface, cfg *config.Config) []agentostemporal.GRPCBackendConfig {
	backends, err := cfg.AgentFW.GRPCBackends()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - grpc backends: %w", err))
	}

	result := make([]agentostemporal.GRPCBackendConfig, 0, len(backends))
	for i := range backends {
		backend := &backends[i]
		result = append(result, agentostemporal.GRPCBackendConfig{
			Name:      backend.Name,
			Target:    backend.Target,
			Authority: backend.Authority,
			Insecure:  backend.Insecure,
			Service:   backend.Service,
			Methods: agentostemporal.GRPCMethodNames{
				Start:   backend.Methods.Start,
				Signal:  backend.Methods.Signal,
				Control: backend.Methods.Control,
				Status:  backend.Methods.Status,
			},
		})
	}

	return result
}

func dshBackends(l logger.Interface, cfg *config.Config) []agentostemporal.DSHBackendConfig {
	backends, err := cfg.AgentFW.DSHBackends()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - dsh backends: %w", err))
	}

	result := make([]agentostemporal.DSHBackendConfig, 0, len(backends))
	for i := range backends {
		backend := &backends[i]
		result = append(result, agentostemporal.DSHBackendConfig{
			Name:       backend.Name,
			Command:    backend.Command,
			Profile:    backend.Profile,
			Args:       backend.Args,
			Env:        backend.Env,
			WorkingDir: backend.WorkingDir,
		})
	}

	return result
}

func backendSelector(l logger.Interface, cfg *config.Config) agentostemporal.RunBackendSelector {
	rules, err := cfg.AgentFW.BackendSelectionRules()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - backend selection rules: %w", err))
	}

	if len(rules) == 0 {
		return nil
	}

	usecaseRules := make([]agentosruntime.BackendSelectionRule, 0, len(rules))
	for _, rule := range rules {
		usecaseRules = append(usecaseRules, agentosruntime.BackendSelectionRule{
			Name:     rule.Name,
			Backend:  rule.Backend,
			AgentID:  rule.AgentID,
			Metadata: rule.Metadata,
			Input:    rule.Input,
		})
	}

	selector, err := agentosruntime.NewRuleBackendSelector(usecaseRules)
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - backend selector: %w", err))
	}

	return selector
}

func temporalExternalBackends(l logger.Interface, cfg *config.Config) []agentostemporal.ExternalBackendConfig {
	backends, err := cfg.AgentFW.TemporalExternalBackends()
	if err != nil {
		l.Fatal(fmt.Errorf("app - Run - temporal external backends: %w", err))
	}

	result := make([]agentostemporal.ExternalBackendConfig, 0, len(backends))
	for _, backend := range backends {
		defaults := make(map[agentoscore.SignalType]string, len(backend.Signals.Defaults))
		for signalType, signalName := range backend.Signals.Defaults {
			defaults[agentoscore.SignalType(signalType)] = signalName
		}

		result = append(result, agentostemporal.ExternalBackendConfig{
			Name:         backend.Name,
			TaskQueue:    backend.TaskQueue,
			WorkflowType: backend.WorkflowType,
			QueryType:    backend.QueryType,
			Signals: agentostemporal.ExternalSignalNames{
				Pause:    backend.Signals.Pause,
				Resume:   backend.Signals.Resume,
				Cancel:   backend.Signals.Cancel,
				Defaults: defaults,
			},
		})
	}

	return result
}
