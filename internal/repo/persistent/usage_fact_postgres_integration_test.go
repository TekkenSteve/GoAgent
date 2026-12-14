//go:build postgres_integration

package persistent

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
)

func usageFactFixture(account string) entity.UsageFact {
	return entity.UsageFact{FactID: "fact", AccountID: account, ProjectID: "project", RunID: "run", PlanID: "plan", NodeID: "node", OperationID: "op", InvocationID: "invocation", Provider: "provider", Model: "model", ProviderRequestID: "request", RawUsage: []byte(`{ "total_tokens": 0, "unknown": [1,2] }`), RawCostDecimal: "0.00000001", PricingState: entity.UsageUnpriced}
}

func TestUsageFactsDurableContract(t *testing.T) {
	t.Parallel()
	pg, _ := newRLSIntegrationDB(t)
	store := NewUsageFactRepo(pg)
	fact := usageFactFixture("facts-alpha")
	const callers = 32
	var wg sync.WaitGroup
	var inserted atomic.Int32
	for range callers {
		wg.Go(func() {
			receipt, err := store.RecordUsageFact(t.Context(), &fact)
			if err != nil {
				t.Errorf("record: %v", err)
				return
			}
			if !receipt.Replay {
				inserted.Add(1)
			}
		})
	}
	wg.Wait()
	if inserted.Load() != 1 {
		t.Fatalf("fresh insert count = %d", inserted.Load())
	}
	if count, err := store.queries.CountUsageFacts(t.Context(), fact.AccountID); err != nil || count != 1 {
		t.Fatalf("row count %d: %v", count, err)
	}
	stored, err := store.GetUsageFact(t.Context(), fact.AccountID, fact.ProjectID, fact.FactID)
	if err != nil || string(stored.Fact.RawUsage) != string(fact.RawUsage) || stored.Fact.AmountNanoUSD != nil || stored.RecordedAt.IsZero() {
		t.Fatalf("unpriced evidence: %+v, %v", stored, err)
	}
	conflict := fact
	conflict.ProviderRequestID = "another-request"
	if _, err := store.RecordUsageFact(t.Context(), &conflict); !errors.Is(err, entity.ErrUsageFactConflict) {
		t.Fatalf("conflict = %v", err)
	}
	conflict = fact
	conflict.ProjectID = "another-project"
	if _, err := store.RecordUsageFact(t.Context(), &conflict); !errors.Is(err, entity.ErrUsageFactConflict) {
		t.Fatalf("scope conflict = %v", err)
	}
	zero := entity.NanoUSD(0)
	fact.FactID, fact.PricingState, fact.AmountNanoUSD, fact.PriceVersion = "zero", entity.UsagePriced, &zero, "price-v1"
	if _, err := store.RecordUsageFact(t.Context(), &fact); err != nil {
		t.Fatal(err)
	}
	// Read through a new adapter: no in-memory evidence/replay state is involved.
	stored, err = NewUsageFactRepo(pg).GetUsageFact(t.Context(), fact.AccountID, fact.ProjectID, fact.FactID)
	if err != nil || stored.Fact.AmountNanoUSD == nil || *stored.Fact.AmountNanoUSD != 0 || stored.Fact.PricingState != entity.UsagePriced {
		t.Fatalf("priced zero: %+v, %v", stored, err)
	}
	if _, err := store.GetUsageFact(t.Context(), fact.AccountID, "wrong-project", fact.FactID); !errors.Is(err, entity.ErrUsageFactNotFound) {
		t.Fatalf("wrong project = %v", err)
	}
	if _, err := pg.Pool.Exec(t.Context(), `UPDATE usage_facts SET model = 'mutated'`); err == nil {
		t.Fatal("immutable evidence allowed update")
	}
	if _, err := pg.Pool.Exec(t.Context(), `DELETE FROM usage_facts`); err == nil {
		t.Fatal("immutable evidence allowed delete")
	}
}

func TestUsageFactsTenantRLS(t *testing.T) {
	t.Parallel()
	pg, appDSN := newRLSIntegrationDB(t)
	admin := NewUsageFactRepo(pg)
	alpha := usageFactFixture("facts-alpha")
	beta := usageFactFixture("facts-beta")
	for _, fact := range []entity.UsageFact{alpha, beta} {
		if _, err := admin.RecordUsageFact(t.Context(), &fact); err != nil {
			t.Fatal(err)
		}
	}
	conn := connectRLSApp(t, t.Context(), appDSN)
	store := &UsageFactRepo{queries: sqlcgen.New(conn)}
	if _, err := store.GetUsageFact(t.Context(), alpha.AccountID, alpha.ProjectID, alpha.FactID); !errors.Is(err, entity.ErrUsageFactNotFound) {
		t.Fatalf("unmarked read: %v", err)
	}
	unmarked := alpha
	unmarked.FactID = "unmarked"
	if _, err := store.RecordUsageFact(t.Context(), &unmarked); err == nil {
		t.Fatal("unmarked write accepted")
	}
	setRLSConfig(t, t.Context(), conn, "app.account_id", alpha.AccountID)
	if _, err := store.GetUsageFact(t.Context(), alpha.AccountID, alpha.ProjectID, alpha.FactID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetUsageFact(t.Context(), beta.AccountID, beta.ProjectID, beta.FactID); !errors.Is(err, entity.ErrUsageFactNotFound) {
		t.Fatalf("cross-tenant read: %v", err)
	}
	beta.FactID = "cross-write"
	if _, err := store.RecordUsageFact(t.Context(), &beta); err == nil {
		t.Fatal("cross-tenant write accepted")
	}
	alpha.FactID = "own-write"
	if _, err := store.RecordUsageFact(t.Context(), &alpha); err != nil {
		t.Fatal(err)
	}
}
