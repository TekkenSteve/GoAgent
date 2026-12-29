package entity

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"
)

// NanoUSD is an exact integer amount: one USD is one billion nanoUSD.
// It represents all eight decimal places of legacy NUMERIC costs without loss.
// No implicit conversion from legacy floating-point Money is provided.
type NanoUSD int64

// UsagePricingState distinguishes a known free invocation from missing pricing.
type UsagePricingState string

const (
	UsagePriced   UsagePricingState = "priced"
	UsageUnpriced UsagePricingState = "unpriced"
)

var (
	ErrInvalidUsageFact  = errors.New("invalid usage fact")
	ErrUsageFactConflict = errors.New("usage fact identity has different content")
	ErrUsageFactNotFound = errors.New("usage fact not found")
	ErrInvalidNanoUSD    = errors.New("decimal cannot be represented exactly as nanoUSD")
)

// UsageFact is immutable evidence, not a charge or a budget authorization.
// FactID is scoped to AccountID; every other field participates in replay identity.
// RawUsage preserves the provider JSON bytes, including unknown and zero-token usage.
// RawCostDecimal preserves the provider's original decimal, even when unpriced.
// PriceVersion identifies the pricing source/version; it is required when priced.
type UsageFact struct {
	FactID            string            `json:"fact_id"`
	AccountID         string            `json:"account_id"`
	ProjectID         string            `json:"project_id"`
	RunID             string            `json:"run_id"`
	PlanID            string            `json:"plan_id"`
	NodeID            string            `json:"node_id"`
	OperationID       string            `json:"operation_id"`
	InvocationID      string            `json:"invocation_id"`
	Provider          string            `json:"provider"`
	Model             string            `json:"model"`
	ProviderRequestID string            `json:"provider_request_id"`
	RawUsage          json.RawMessage   `json:"raw_usage"`
	RawCostDecimal    string            `json:"raw_cost_decimal"`
	PriceVersion      string            `json:"price_version"`
	PricingState      UsagePricingState `json:"pricing_state"`
	AmountNanoUSD     *NanoUSD          `json:"amount_nano_usd"`
}

// StoredUsageFact carries database-assigned receipt time separately from evidence.
type StoredUsageFact struct {
	Fact       UsageFact
	RecordedAt time.Time
}

// UsageFactReceipt acknowledges durable storage (or identical durable replay).
type UsageFactReceipt struct {
	StoredUsageFact
	Replay bool
}

// Validate imposes no balance or token-count requirement.
func (f *UsageFact) Validate() error {
	if f == nil {
		return fmt.Errorf("%w: nil fact", ErrInvalidUsageFact)
	}

	if err := f.validateScope(); err != nil {
		return err
	}

	for _, id := range []string{f.FactID, f.AccountID, f.ProjectID, f.RunID, f.OperationID, f.InvocationID, f.Provider, f.Model} {
		if strings.TrimSpace(id) == "" {
			return fmt.Errorf("%w: identity/provider/model required", ErrInvalidUsageFact)
		}
	}

	if !json.Valid(f.RawUsage) {
		return fmt.Errorf("%w: raw usage must be JSON", ErrInvalidUsageFact)
	}

	if f.RawCostDecimal != "" && !isUSDDecimal(f.RawCostDecimal) {
		return fmt.Errorf("%w: raw cost must be a nonnegative decimal", ErrInvalidUsageFact)
	}

	return f.validatePricing()
}

func (f *UsageFact) validateScope() error {
	if (strings.TrimSpace(f.PlanID) == "") != (strings.TrimSpace(f.NodeID) == "") {
		return fmt.Errorf("%w: plan and node must both be present or absent", ErrInvalidUsageFact)
	}

	return nil
}

func (f *UsageFact) validatePricing() error {
	switch f.PricingState {
	case UsagePriced:
		if f.AmountNanoUSD == nil || *f.AmountNanoUSD < 0 || strings.TrimSpace(f.PriceVersion) == "" {
			return fmt.Errorf("%w: priced requires nonnegative amount and price version", ErrInvalidUsageFact)
		}
	case UsageUnpriced:
		if f.AmountNanoUSD != nil {
			return fmt.Errorf("%w: unpriced must not carry an amount", ErrInvalidUsageFact)
		}
	default:
		return fmt.Errorf("%w: explicit pricing state required", ErrInvalidUsageFact)
	}

	return nil
}

// Digest binds all evidence, including exact raw JSON bytes, to its identity.
// Receipt time is deliberately not caller-controlled or part of this digest.
func (f *UsageFact) Digest() (string, error) {
	if err := f.Validate(); err != nil {
		return "", err
	}

	raw := string(f.RawUsage)
	evidence := *f
	evidence.RawUsage = nil

	payload, err := json.Marshal(struct {
		Version string
		Fact    UsageFact
		Raw     string
	}{"usage-fact:v1", evidence, raw})
	if err != nil {
		return "", fmt.Errorf("usage fact digest: %w", err)
	}

	digest := sha256.Sum256(payload)

	return hex.EncodeToString(digest[:]), nil
}

// ParseNanoUSD parses decimal USD exactly, rejecting rounding and overflow.
// Extra fractional trailing zeros are harmless; nonzero sub-nano digits fail.
func ParseNanoUSD(decimal string) (NanoUSD, error) {
	if !isUSDDecimal(decimal) {
		return 0, ErrInvalidNanoUSD
	}

	const decimalParts = 2

	parts := strings.SplitN(decimal, ".", decimalParts)

	fraction := ""
	if len(parts) == decimalParts {
		fraction = strings.TrimRight(parts[1], "0")
	}

	const precision = 9
	if len(fraction) > precision {
		return 0, ErrInvalidNanoUSD
	}

	digits := parts[0] + fraction + strings.Repeat("0", precision-len(fraction))

	const decimalBase = 10

	amount, ok := new(big.Int).SetString(digits, decimalBase)
	if !ok || !amount.IsInt64() {
		return 0, ErrInvalidNanoUSD
	}

	return NanoUSD(amount.Int64()), nil
}

func isUSDDecimal(value string) bool {
	parts := strings.Split(value, ".")

	const decimalParts = 2
	if len(parts) > decimalParts {
		return false
	}

	for _, part := range parts {
		if part == "" {
			return false
		}

		for _, char := range part {
			if char < '0' || char > '9' {
				return false
			}
		}
	}

	return true
}
