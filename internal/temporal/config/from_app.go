package config

import appconfig "github.com/TekkenSteve/GoAgent/config"

// FromAppConfig maps application config into the Temporal control-plane config model.
func FromAppConfig(cfg *appconfig.Config) Config {
	base := Default()

	base.Enabled = cfg.AgentFW.Enabled

	base.Temporal.Address = cfg.AgentFW.TemporalAddress
	base.Temporal.Namespace = cfg.AgentFW.TemporalNamespace
	base.Temporal.TaskQueues = TaskQueues{
		PlanControl:     cfg.AgentFW.TemporalPlanControlTaskQueue,
		PlanActivity:    cfg.AgentFW.TemporalPlanActivityTaskQueue,
		ProcessControl:  cfg.AgentFW.TemporalProcessControlTaskQueue,
		ProcessActivity: cfg.AgentFW.TemporalProcessActivityTaskQueue,
		Nexus:           cfg.AgentFW.TemporalNexusTaskQueue,
	}
	base.Temporal.NexusEndpoint = cfg.AgentFW.TemporalNexusEndpoint
	base.Temporal.MaxConcurrentWorkflowTaskPollers = cfg.AgentFW.MaxConcurrentWorkflowTaskPollers
	base.Temporal.MaxConcurrentActivityTaskPollers = cfg.AgentFW.MaxConcurrentActivityTaskPollers
	base.Temporal.MaxConcurrentActivityExecution = cfg.AgentFW.MaxConcurrentActivityExecution

	return base
}
