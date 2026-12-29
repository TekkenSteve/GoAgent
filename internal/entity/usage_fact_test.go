package entity

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestParseNanoUSD(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		decimal string
		want    NanoUSD
		invalid bool
	}{
		{"0", 0, false},
		{"0.00000001", 10, false},
		{"1.23456789", 1234567890, false},
		{"0.0000000010", 1, false},
		{"9223372036.854775807", NanoUSD(9223372036854775807), false},
		{"9223372036.854775808", 0, true},
		{"0.0000000001", 0, true},
		{"-1", 0, true},
		{"NaN", 0, true},
		{"1e-8", 0, true},
		{"", 0, true},
	} {
		t.Run(tc.decimal, func(t *testing.T) {
			t.Parallel()

			got, err := ParseNanoUSD(tc.decimal)
			if tc.invalid {
				if !errors.Is(err, ErrInvalidNanoUSD) {
					t.Fatalf("error = %v", err)
				}

				return
			}

			if err != nil || got != tc.want {
				t.Fatalf("got %d, %v; want %d", got, err, tc.want)
			}
		})
	}
}

func TestUsageFactPricingAndDigest(t *testing.T) {
	t.Parallel()

	fact := UsageFact{FactID: "f", AccountID: "a", ProjectID: "p", RunID: "r", PlanID: "plan", NodeID: "n", OperationID: "o", InvocationID: "i", Provider: "provider", Model: "m", RawUsage: json.RawMessage(`{"total_tokens":0}`), PricingState: UsageUnpriced}

	original, err := fact.Digest()
	if err != nil {
		t.Fatal(err)
	}

	zero := NanoUSD(0)
	fact.PricingState, fact.AmountNanoUSD, fact.PriceVersion = UsagePriced, &zero, "provider:v1"

	priced, err := fact.Digest()
	if err != nil || priced == original {
		t.Fatalf("priced zero indistinguishable: %v", err)
	}

	fact.PricingState = UsageUnpriced
	if !errors.Is(fact.Validate(), ErrInvalidUsageFact) {
		t.Fatal("unpriced accepted an amount")
	}

	fact.AmountNanoUSD = nil

	fact.PricingState = UsagePriced
	if !errors.Is(fact.Validate(), ErrInvalidUsageFact) {
		t.Fatal("priced accepted absent amount")
	}
}

func TestUsageFactDigestBindsEveryField(t *testing.T) {
	t.Parallel()

	fact := UsageFact{FactID: "f", AccountID: "a", ProjectID: "p", RunID: "r", PlanID: "plan", NodeID: "n", OperationID: "o", InvocationID: "i", Provider: "provider", Model: "m", RawUsage: json.RawMessage(`{}`), PricingState: UsageUnpriced}

	original, err := fact.Digest()
	if err != nil {
		t.Fatal(err)
	}

	for _, field := range []string{"fact_id", "account_id", "project_id", "run_id", "plan_id", "node_id", "operation_id", "invocation_id", "provider", "model", "provider_request_id", "raw_cost_decimal", "price_version", "raw_usage"} {
		t.Run(field, func(t *testing.T) {
			t.Parallel()
			changed := changedUsageFact(t, &fact, field)

			digest, err := changed.Digest()
			if err != nil || digest == original {
				t.Fatalf("field not bound: %v", err)
			}
		})
	}
}

func changedUsageFact(t *testing.T, fact *UsageFact, field string) UsageFact {
	t.Helper()

	encoded, marshalErr := json.Marshal(fact)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}

	fields[field] = json.RawMessage(`"different"`)
	if field == "raw_cost_decimal" {
		fields[field] = json.RawMessage(`"0.01"`)
	}

	changedJSON, err := json.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}

	var changed UsageFact
	if err := json.Unmarshal(changedJSON, &changed); err != nil {
		t.Fatal(err)
	}

	return changed
}

func TestUsageFactOptionalPlanScope(t *testing.T) {
	t.Parallel()

	var absent *UsageFact
	if !errors.Is(absent.Validate(), ErrInvalidUsageFact) {
		t.Fatal("nil fact accepted")
	}

	fact := UsageFact{FactID: "f", AccountID: "a", ProjectID: "p", RunID: "r", OperationID: "o", InvocationID: "i", Provider: "provider", Model: "m", RawUsage: json.RawMessage(`{}`), PricingState: UsageUnpriced}
	if err := fact.Validate(); err != nil {
		t.Fatalf("run-only scope: %v", err)
	}

	fact.PlanID = "plan"
	if !errors.Is(fact.Validate(), ErrInvalidUsageFact) {
		t.Fatal("plan without node accepted")
	}

	fact.PlanID, fact.NodeID = "", "node"
	if !errors.Is(fact.Validate(), ErrInvalidUsageFact) {
		t.Fatal("node without plan accepted")
	}
}
