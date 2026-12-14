package response

import (
	"encoding/json"
	"time"
)

// AgentOSStoredUsageFact is the public REST representation of a persisted,
// immutable usage fact.
type AgentOSStoredUsageFact struct {
	FactID            string          `json:"fact_id"`
	AccountID         string          `json:"account_id"`
	ProjectID         string          `json:"project_id"`
	RunID             string          `json:"run_id"`
	PlanID            string          `json:"plan_id,omitempty"`
	NodeID            string          `json:"node_id,omitempty"`
	OperationID       string          `json:"operation_id"`
	InvocationID      string          `json:"invocation_id"`
	Provider          string          `json:"provider"`
	Model             string          `json:"model"`
	ProviderRequestID string          `json:"provider_request_id,omitempty"`
	RawUsage          json.RawMessage `json:"raw_usage"`
	RawCostDecimal    string          `json:"raw_cost_decimal,omitempty"`
	PriceVersion      string          `json:"price_version,omitempty"`
	PricingState      string          `json:"pricing_state"`
	AmountNanoUSD     *int64          `json:"amount_nano_usd,omitempty"`
	RecordedAt        time.Time       `json:"recorded_at"`
}

// AgentOSUsageFactReceipt acknowledges durable storage (or idempotent replay)
// of a usage fact.
type AgentOSUsageFactReceipt struct {
	Fact   AgentOSStoredUsageFact `json:"fact"`
	Replay bool                   `json:"replay"`
}
