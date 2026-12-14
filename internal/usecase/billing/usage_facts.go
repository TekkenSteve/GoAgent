package billing

import (
	"context"

	"github.com/TekkenSteve/GoAgent/internal/entity"
)

// UsageFactStore is the sole evidence port for future gateway hooks and relays.
// RecordUsageFact must acknowledge only committed storage, replay identical
// content, and reject conflicting identities. It never authorizes spending.
// GetUsageFact allows a future settlement relay to read evidence without making
// mutable settlement state part of the immutable fact.
type UsageFactStore interface {
	RecordUsageFact(context.Context, *entity.UsageFact) (entity.UsageFactReceipt, error)
	GetUsageFact(ctx context.Context, accountID, projectID, factID string) (entity.StoredUsageFact, error)
}

// FactRecorder records evidence independently of legacy billing and balances.
// It is intentionally not connected to the default execution path.
type FactRecorder struct{ store UsageFactStore }

// NewFactRecorder creates an explicit opt-in evidence recorder.
func NewFactRecorder(store UsageFactStore) *FactRecorder { return &FactRecorder{store: store} }

// Record validates evidence without requiring tokens, funds, or a known price.
func (r *FactRecorder) Record(ctx context.Context, fact *entity.UsageFact) (entity.UsageFactReceipt, error) {
	if err := fact.Validate(); err != nil {
		return entity.UsageFactReceipt{}, err
	}

	return r.store.RecordUsageFact(ctx, fact)
}

// Get retrieves one tenant-scoped immutable usage fact by identity.
func (r *FactRecorder) Get(ctx context.Context, accountID, projectID, factID string) (entity.StoredUsageFact, error) {
	return r.store.GetUsageFact(ctx, accountID, projectID, factID)
}
