package temporal

import (
	agentfwconfig "github.com/TekkenSteve/GoAgent/internal/temporal/config"
)

func temporalConfig(cfg *BackboneConfig) agentfwconfig.Temporal {
	base := agentfwconfig.Default().Temporal
	base.TaskQueues = agentfwconfig.TaskQueues{}

	if cfg.TemporalAddress != "" {
		base.Address = cfg.TemporalAddress
	}

	if cfg.TemporalNamespace != "" {
		base.Namespace = cfg.TemporalNamespace
	}

	if cfg.NexusEndpoint != "" {
		base.NexusEndpoint = cfg.NexusEndpoint
	}

	if len(cfg.NexusPeers) > 0 {
		base.NexusPeers = cfg.NexusPeers
	}

	base.TaskQueues = cfg.TemporalTaskQueues.agentFWTaskQueues()

	return base
}

// workerNexusEndpoint resolves the Nexus endpoint name for a worker runtime,
// falling back to the framework default when the deployment sets none.
func workerNexusEndpoint(cfg *WorkerConfig) string {
	if cfg != nil && cfg.NexusEndpoint != "" {
		return cfg.NexusEndpoint
	}

	return agentfwconfig.DefaultNexusEndpoint
}
