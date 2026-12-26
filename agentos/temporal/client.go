package temporal

import (
	agentfwconfig "github.com/TekkenSteve/GoAgent/internal/temporal/config"
	agentfwruntime "github.com/TekkenSteve/GoAgent/internal/temporal/runtime"
	"go.temporal.io/sdk/client"
)

func dialTemporalClient(cfg *agentfwconfig.Temporal) (client.Client, error) {
	return client.Dial(client.Options{
		HostPort:           cfg.Address,
		Namespace:          cfg.Namespace,
		ContextPropagators: agentfwruntime.DefaultContextPropagators(),
	})
}
