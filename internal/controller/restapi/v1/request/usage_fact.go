package request

import "encoding/json"

// AgentOSRecordUsageFact is the REST payload submitted by Bifrost, another AI
// gateway, or an external runtime to record one immutable LLM usage fact.
// Account identity is always derived from the authenticated principal.
type AgentOSRecordUsageFact struct {
	FactID            string          `json:"fact_id"             validate:"required"`
	ProjectID         string          `json:"project_id"          validate:"required"`
	RunID             string          `json:"run_id"              validate:"required"`
	PlanID            string          `json:"plan_id,omitempty"`
	NodeID            string          `json:"node_id,omitempty"`
	OperationID       string          `json:"operation_id"        validate:"required"`
	InvocationID      string          `json:"invocation_id"       validate:"required"`
	Provider          string          `json:"provider"            validate:"required"`
	Model             string          `json:"model"               validate:"required"`
	ProviderRequestID string          `json:"provider_request_id,omitempty"`
	RawUsage          json.RawMessage `json:"raw_usage"           validate:"required"`
	RawCostDecimal    string          `json:"raw_cost_decimal,omitempty"`
	PriceVersion      string          `json:"price_version,omitempty"`
	PricingState      string          `json:"pricing_state"       validate:"required,oneof=priced unpriced"`
	AmountNanoUSD     *int64          `json:"amount_nano_usd,omitempty"`
}
