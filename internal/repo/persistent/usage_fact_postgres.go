package persistent

import (
	"context"
	"errors"
	"fmt"

	"github.com/TekkenSteve/GoAgent/internal/entity"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/billing"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// UsageFactRepo persists evidence independently of balances and legacy billing.
// Its pool must carry the deployment's tenant/system RLS session configuration.
// Writes use autocommit; no receipt escapes an uncommitted caller transaction.
type UsageFactRepo struct{ queries *sqlcgen.Queries }

var _ billing.UsageFactStore = (*UsageFactRepo)(nil)

// NewUsageFactRepo creates the opt-in PostgreSQL evidence adapter.
func NewUsageFactRepo(pg *postgres.Postgres) *UsageFactRepo {
	return &UsageFactRepo{queries: sqlcgen.New(pg.Pool)}
}

// RecordUsageFact appends once, or reads the committed winner after a conflict.
// Separate statements intentionally give the losing concurrent INSERT a fresh
// READ COMMITTED snapshot; a single INSERT/SELECT CTE can miss the winner.
func (r *UsageFactRepo) RecordUsageFact(ctx context.Context, fact *entity.UsageFact) (entity.UsageFactReceipt, error) {
	digest, err := fact.Digest()
	if err != nil {
		return entity.UsageFactReceipt{}, err
	}

	amount := pgtype.Int8{}
	if fact.AmountNanoUSD != nil {
		amount = pgtype.Int8{Int64: int64(*fact.AmountNanoUSD), Valid: true}
	}

	row, err := r.queries.InsertUsageFact(ctx, sqlcgen.InsertUsageFactParams{
		AccountID: fact.AccountID, FactID: fact.FactID, ProjectID: fact.ProjectID,
		RunID: fact.RunID, PlanID: fact.PlanID, NodeID: fact.NodeID,
		OperationID: fact.OperationID, InvocationID: fact.InvocationID,
		Provider: fact.Provider, Model: fact.Model, ProviderRequestID: fact.ProviderRequestID,
		RawUsage: fact.RawUsage, RawCostDecimal: fact.RawCostDecimal,
		PriceVersion: fact.PriceVersion, PricingState: string(fact.PricingState),
		AmountNanoUsd: amount, PayloadDigest: digest,
	})

	replay := errors.Is(err, pgx.ErrNoRows)
	if replay {
		row, err = r.queries.GetUsageFact(ctx, sqlcgen.GetUsageFactParams{AccountID: fact.AccountID, FactID: fact.FactID})
	}

	if err != nil {
		return entity.UsageFactReceipt{}, fmt.Errorf("record usage fact: %w", err)
	}

	if row.PayloadDigest != digest {
		return entity.UsageFactReceipt{}, entity.ErrUsageFactConflict
	}

	return entity.UsageFactReceipt{StoredUsageFact: storedUsageFact(&row), Replay: replay}, nil
}

// GetUsageFact requires both account and project scope; a wrong scope is absent.
func (r *UsageFactRepo) GetUsageFact(ctx context.Context, accountID, projectID, factID string) (entity.StoredUsageFact, error) {
	row, err := r.queries.GetUsageFact(ctx, sqlcgen.GetUsageFactParams{AccountID: accountID, FactID: factID})
	if errors.Is(err, pgx.ErrNoRows) {
		return entity.StoredUsageFact{}, entity.ErrUsageFactNotFound
	}

	if err != nil {
		return entity.StoredUsageFact{}, fmt.Errorf("get usage fact: %w", err)
	}

	if row.ProjectID != projectID {
		return entity.StoredUsageFact{}, entity.ErrUsageFactNotFound
	}

	return storedUsageFact(&row), nil
}

func storedUsageFact(row *sqlcgen.UsageFact) entity.StoredUsageFact {
	fact := entity.UsageFact{
		AccountID: row.AccountID, FactID: row.FactID, ProjectID: row.ProjectID,
		RunID: row.RunID, PlanID: row.PlanID, NodeID: row.NodeID,
		OperationID: row.OperationID, InvocationID: row.InvocationID,
		Provider: row.Provider, Model: row.Model, ProviderRequestID: row.ProviderRequestID,
		RawUsage: row.RawUsage, RawCostDecimal: row.RawCostDecimal,
		PriceVersion: row.PriceVersion, PricingState: entity.UsagePricingState(row.PricingState),
	}
	if row.AmountNanoUsd.Valid {
		amount := entity.NanoUSD(row.AmountNanoUsd.Int64)
		fact.AmountNanoUSD = &amount
	}

	return entity.StoredUsageFact{Fact: fact, RecordedAt: row.RecordedAt}
}
