// Package config provides runtime settings for the Temporal control plane,
// including client connection and task queue configuration.
package config

import (
	"errors"
	"fmt"
)

const (
	defaultMaxConcurrentWorkflowTaskPollers = 2
	defaultMaxConcurrentActivityTaskPollers = 2
	defaultMaxConcurrentActivityExecution   = 100
)

// Config contains Temporal control-plane settings.
type Config struct {
	Enabled  bool
	Temporal Temporal
}

// Temporal config controls SDK client/worker bootstrap settings.
type Temporal struct {
	Address    string
	Namespace  string
	TaskQueues TaskQueues
	// NexusEndpoint names the deployment's Nexus endpoint: the caller-visible
	// handle for the AgentOS run service.
	NexusEndpoint string
	// NexusPeers maps a peer town to the Nexus endpoint that reaches it. A plan
	// node names its peer; a node that names none uses NexusEndpoint.
	NexusPeers map[string]string

	MaxConcurrentWorkflowTaskPollers int
	MaxConcurrentActivityTaskPollers int
	MaxConcurrentActivityExecution   int
}

// DefaultNexusEndpoint is the endpoint name the deployment script creates when
// no override is configured.
const DefaultNexusEndpoint = "agentos"

// TaskQueues names the Temporal queues used by each control-plane workload class.
type TaskQueues struct {
	PlanControl     string
	PlanActivity    string
	ProcessControl  string
	ProcessActivity string
	// Nexus is the router queue hosting the Nexus service that fronts the
	// AgentOS run API. It is separate from the workload queues so Nexus routing
	// scales and deploys independently of plan execution.
	Nexus string
}

// ErrTemporalTaskQueuesInvalid reports that the Temporal task queues are
// missing or not mutually distinct; it is returned by TaskQueues.Validate.
var ErrTemporalTaskQueuesInvalid = errors.New("agentfw temporal task queues: invalid")

// DefaultTaskQueues returns the production-oriented AgentOS queue split.
func DefaultTaskQueues() TaskQueues {
	return TaskQueues{
		PlanControl:     "agentos-plan-control",
		PlanActivity:    "agentos-plan-activity",
		ProcessControl:  "agentos-process-control",
		ProcessActivity: "agentos-process-activity",
		Nexus:           "agentos-nexus",
	}
}

// QueueNames returns unique queue names in a stable worker startup order.
func (q *TaskQueues) QueueNames() []string {
	if q == nil {
		return nil
	}

	ordered := []string{
		q.PlanControl,
		q.PlanActivity,
		q.ProcessControl,
		q.ProcessActivity,
		q.Nexus,
	}

	seen := make(map[string]struct{}, len(ordered))

	names := make([]string, 0, len(ordered))
	for _, name := range ordered {
		if name == "" {
			continue
		}

		if _, ok := seen[name]; ok {
			continue
		}

		seen[name] = struct{}{}
		names = append(names, name)
	}

	return names
}

// Validate ensures every workload class has an explicit, distinct queue.
func (q *TaskQueues) Validate() error {
	if q == nil {
		return fmt.Errorf("%w: task queues are required", ErrTemporalTaskQueuesInvalid)
	}

	fields := []struct {
		label string
		value string
	}{
		{label: "plan control", value: q.PlanControl},
		{label: "plan activity", value: q.PlanActivity},
		{label: "process control", value: q.ProcessControl},
		{label: "process activity", value: q.ProcessActivity},
		{label: "nexus", value: q.Nexus},
	}

	seen := make(map[string]string, len(fields))
	for _, field := range fields {
		if field.value == "" {
			return fmt.Errorf("%w: %s task queue is required", ErrTemporalTaskQueuesInvalid, field.label)
		}

		if existing, ok := seen[field.value]; ok {
			return fmt.Errorf("%w: %s and %s use the same task queue %q", ErrTemporalTaskQueuesInvalid, existing, field.label, field.value)
		}

		seen[field.value] = field.label
	}

	return nil
}

// Default returns a conservative baseline configuration.
func Default() Config {
	return Config{
		Enabled: false,
		Temporal: Temporal{
			Address:       "127.0.0.1:7233",
			Namespace:     "default",
			TaskQueues:    DefaultTaskQueues(),
			NexusEndpoint: DefaultNexusEndpoint,

			MaxConcurrentWorkflowTaskPollers: defaultMaxConcurrentWorkflowTaskPollers,
			MaxConcurrentActivityTaskPollers: defaultMaxConcurrentActivityTaskPollers,
			MaxConcurrentActivityExecution:   defaultMaxConcurrentActivityExecution,
		},
	}
}
