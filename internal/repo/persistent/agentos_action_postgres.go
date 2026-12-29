package persistent

import (
	"context"
	"fmt"
	"time"

	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosaction"
	"github.com/jackc/pgx/v5"
)

// actionTable is the governed-actions half of the platform projection protocol:
// every method wraps one generated statement, and nothing else. Marshaling,
// idempotent replay, conflict resolution and transaction handling live in the
// shared protocols, so this adapter is the only place the action SQL surface
// appears.
type actionTable struct {
	queries *sqlcgen.Queries
}

func (t actionTable) withTx(tx pgx.Tx) platformTable[agentos.GovernedActionSpec, agentos.GovernedActionStatus] {
	return actionTable{queries: t.queries.WithTx(tx)}
}

func (t actionTable) selectRecordByKey(ctx context.Context, scope platformScope) (specJSON, statusJSON []byte, queryErr error) {
	row, err := t.queries.GetGovernedActionByIdempotencyKey(ctx, sqlcgen.GetGovernedActionByIdempotencyKeyParams{
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		IdempotencyKey: scope.IdempotencyKey,
	})
	if err != nil {
		return nil, nil, err
	}

	return row.SpecJson, row.StatusJson, nil
}

func (t actionTable) selectRecordByID(ctx context.Context, scope platformScope) (specJSON, statusJSON []byte, queryErr error) {
	row, err := t.queries.GetGovernedActionByID(ctx, scope.RecordID)
	if err != nil {
		return nil, nil, err
	}

	return row.SpecJson, row.StatusJson, nil
}

func (t actionTable) insertRecord(ctx context.Context, spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus, specJSON, statusJSON []byte) ([]byte, error) {
	return t.queries.InsertGovernedAction(ctx, actionInsertParams(spec, status, specJSON, statusJSON))
}

// actionInsertParams builds the stored row's columns from the record's
// identity, its denormalized filter columns and the two documents. The workset
// table carries the same column set, so its binding is structurally identical:
// sqlc generates one parameter struct per statement, and Go cannot map two
// generated structs through one builder. The duplication is the price of the
// tables being separate; it is not shared logic.
//
//nolint:dupl // one parameter binding per platform table, mirrored by worksetInsertParams
func actionInsertParams(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus, specJSON, statusJSON []byte) sqlcgen.InsertGovernedActionParams {
	return sqlcgen.InsertGovernedActionParams{
		ActionID:       spec.ActionID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		ProcessID:      spec.ProcessID,
		ResourceKind:   string(spec.Resource.Kind),
		ResourceID:     spec.Resource.ResourceID,
		Kind:           string(spec.Kind),
		LifecycleState: status.LifecycleState,
		IdempotencyKey: spec.IdempotencyKey,
		SpecJson:       specJSON,
		StatusJson:     statusJSON,
		RequestedAt:    optionalTimestamptz(spec.RequestedAt),
		UpdatedAt:      status.UpdatedAt,
	}
}

func (t actionTable) updateRecordStatus(_ context.Context, scope platformScope, _ *agentos.GovernedActionStatus, _ []byte) (int64, error) {
	return 0, agentosaction.ActionStateConflict(scope.RecordID)
}

func (t actionTable) claimStatusKey(ctx context.Context, scope platformScope, statusJSON []byte) ([]byte, error) {
	return t.queries.ClaimGovernedActionStatusUpdate(ctx, sqlcgen.ClaimGovernedActionStatusUpdateParams{
		ActionID:       scope.RecordID,
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		IdempotencyKey: scope.IdempotencyKey,
		StatusJson:     statusJSON,
	})
}

func (t actionTable) readStatusKey(ctx context.Context, scope platformScope) (storedJSON []byte, queryErr error) {
	return t.queries.GetGovernedActionStatusUpdate(ctx, sqlcgen.GetGovernedActionStatusUpdateParams{
		ActionID:       scope.RecordID,
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		IdempotencyKey: scope.IdempotencyKey,
	})
}

func (t actionTable) recordScope(spec *agentos.GovernedActionSpec) platformScope {
	return platformScope{
		RecordID:       spec.ActionID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		IdempotencyKey: spec.IdempotencyKey,
	}
}

func (t actionTable) statusScope(status *agentos.GovernedActionStatus, idempotencyKey string) platformScope {
	return platformScope{
		RecordID:       status.ActionID,
		AccountID:      status.AccountID,
		ProjectID:      status.ProjectID,
		IdempotencyKey: idempotencyKey,
	}
}

func (t actionTable) normalizeStatus(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus) *agentos.GovernedActionStatus {
	normalized := normalizePostgresActionStatus(spec, status)

	return &normalized
}

func (t actionTable) notFound(scope platformScope) error {
	return fmt.Errorf("%w: action %q not found", agentoscore.ErrInvalidGovernedActionScope, scope.RecordID)
}

func (t actionTable) alreadyExists(scope platformScope) error {
	return fmt.Errorf("%w: action %q already exists", agentoscore.ErrInvalidGovernedAction, scope.RecordID)
}

func (t actionTable) tenantMismatch(spec *agentos.GovernedActionSpec, scope platformScope) error {
	return platformTenantMismatch(agentoscore.ErrInvalidGovernedActionScope, "action", "is outside tenant scope", spec.AccountID, spec.ProjectID, scope)
}

func (t actionTable) statusTenantMismatch(spec *agentos.GovernedActionSpec, scope platformScope) error {
	return platformTenantMismatch(agentoscore.ErrInvalidGovernedActionScope, "action", "status is outside tenant scope", spec.AccountID, spec.ProjectID, scope)
}

// AgentOSActionRepo persists governed action projections.
type AgentOSActionRepo struct {
	*postgres.Postgres

	table actionTable
}

// NewAgentOSActionRepo creates a Postgres-backed governed action repository.
func NewAgentOSActionRepo(pg *postgres.Postgres) *AgentOSActionRepo {
	return &AgentOSActionRepo{Postgres: pg, table: actionTable{queries: sqlcgen.New(pg.Pool)}}
}

// CreateAction validates and persists a governed action spec with its initial status, returning the stored status and whether the action was newly created.
func (r *AgentOSActionRepo) CreateAction(ctx context.Context, spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus) (agentos.GovernedActionStatus, bool, error) {
	if err := agentos.ValidateGovernedActionSpec(spec); err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	if status == nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("%w: action status is required", agentoscore.ErrInvalidGovernedAction)
	}

	return createPlatformRecord(ctx, r.table, "AgentOSActionRepo - CreateAction", spec, status, agentosaction.ValidateActionStartIdempotency)
}

// GetAction loads a governed action by reference, returning its spec, status, and whether it exists.
func (r *AgentOSActionRepo) GetAction(ctx context.Context, ref agentos.ActionRef) (agentos.GovernedActionSpec, agentos.GovernedActionStatus, bool, error) {
	if err := agentos.ValidateActionRef(ref); err != nil {
		return agentos.GovernedActionSpec{}, agentos.GovernedActionStatus{}, false, err
	}

	scope := platformScope{RecordID: ref.ActionID, AccountID: ref.AccountID, ProjectID: ref.ProjectID}

	return getPlatformRecord[agentos.GovernedActionSpec, agentos.GovernedActionStatus](ctx, r.table, "AgentOSActionRepo - GetAction", scope)
}

// ListActions returns governed action statuses matching the given scope filters.
func (r *AgentOSActionRepo) ListActions(ctx context.Context, scope *agentos.ActionScope) ([]agentos.GovernedActionStatus, error) {
	if err := agentos.ValidateActionScope(scope); err != nil {
		return nil, err
	}

	rows, err := r.table.queries.ListGovernedActions(ctx, actionListParams(scope))

	return listRecords("AgentOSActionRepo - ListActions", rows, err, func(row *[]byte) (agentos.GovernedActionStatus, error) {
		return decodeProcessPlatformJSON[agentos.GovernedActionStatus]("AgentOSActionRepo - ListActions", *row)
	})
}

// UpdateActionStatus applies a governed action status update idempotently and returns the resulting status.
func (r *AgentOSActionRepo) UpdateActionStatus(ctx context.Context, expected, status *agentos.GovernedActionStatus, idempotencyKey string) (agentos.GovernedActionStatus, error) {
	if err := agentosaction.ValidateActionStatusTransitionInput(expected, status, idempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	spec, _, exists, err := r.GetAction(ctx, agentos.ActionRef{ActionID: status.ActionID, AccountID: status.AccountID, ProjectID: status.ProjectID})
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	if !exists {
		return agentos.GovernedActionStatus{}, r.table.notFound(r.table.statusScope(status, idempotencyKey))
	}

	prepared := normalizePostgresActionStatus(&spec, status)

	statusJSON, err := marshalProcessPlatformJSON("action CAS status", &prepared)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	expectedJSON, err := marshalProcessPlatformJSON("action CAS expected", expected)
	if err != nil {
		return agentos.GovernedActionStatus{}, err
	}

	scope := r.table.statusScope(status, idempotencyKey)

	return applyPlatformClaim(ctx, r.Postgres, "action CAS",
		func(ctx context.Context, tx pgx.Tx) (bool, agentos.GovernedActionStatus, error) {
			return claimPlatformStatus(ctx, r.table.withTx(tx), "action CAS", scope, statusJSON)
		},
		func(ctx context.Context, tx pgx.Tx) error {
			if _, err := r.table.queries.WithTx(tx).LockGovernedActionProjection(ctx, sqlcgen.LockGovernedActionProjectionParams{ActionID: scope.RecordID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}); err != nil {
				return fmt.Errorf("action CAS lock: %w", err)
			}

			rows, err := r.table.queries.WithTx(tx).CompareAndSwapGovernedActionProjection(ctx, sqlcgen.CompareAndSwapGovernedActionProjectionParams{
				ActionID: scope.RecordID, AccountID: scope.AccountID, ProjectID: scope.ProjectID,
				LifecycleState: prepared.LifecycleState, StatusJson: statusJSON, UpdatedAt: prepared.UpdatedAt,
				ExpectedStatus: expectedJSON, ResolveApproval: expected.ApprovalState == agentos.ActionApprovalPending && prepared.ApprovalState != agentos.ActionApprovalPending,
			})
			if err != nil {
				return fmt.Errorf("action CAS update: %w", err)
			}

			if rows == 0 {
				return agentosaction.ActionStateConflict(status.ActionID)
			}

			return nil
		})
}

// ReplayActionStatus returns the status a prior idempotent update recorded.
// The claim-table read is tenant-scoped by the key it looks up, so a key
// found under another tenant's action answers as not-a-replay.
func (r *AgentOSActionRepo) ReplayActionStatus(ctx context.Context, ref agentos.ActionRef, idempotencyKey string) (agentos.GovernedActionStatus, bool, error) {
	if err := agentos.ValidateActionRef(ref); err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	if idempotencyKey == "" {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("%w: replay idempotency key is required", agentoscore.ErrInvalidGovernedAction)
	}

	storedJSON, err := r.table.readStatusKey(ctx, platformScope{
		RecordID:       ref.ActionID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		IdempotencyKey: idempotencyKey,
	})
	if missingRow(err) {
		return agentos.GovernedActionStatus{}, false, nil
	}

	if err != nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("AgentOSActionRepo - ReplayActionStatus: %w", err)
	}

	replayed, err := decodeProcessPlatformJSON[agentos.GovernedActionStatus]("AgentOSActionRepo - ReplayActionStatus", storedJSON)
	if err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	return replayed, true, nil
}

// ListActionsApprovalExpired returns actions still waiting for approval past
// their configured deadline, across tenants: the expiry sweep is a system
// concern, not a tenant query.
func (r *AgentOSActionRepo) ListActionsApprovalExpired(ctx context.Context, now time.Time) ([]agentosaction.ExpiredApproval, error) {
	rows, err := r.table.queries.ListGovernedActionsApprovalExpired(ctx, sqlcgen.ListGovernedActionsApprovalExpiredParams{
		UpdatedAt: now,
		Limit:     actionExpirySweepLimit,
	})

	return listRecords("AgentOSActionRepo - ListActionsApprovalExpired", rows, err, func(row *sqlcgen.ListGovernedActionsApprovalExpiredRow) (agentosaction.ExpiredApproval, error) {
		spec, err := decodeProcessPlatformJSON[agentos.GovernedActionSpec]("AgentOSActionRepo - ListActionsApprovalExpired spec", row.SpecJson)
		if err != nil {
			return agentosaction.ExpiredApproval{}, err
		}

		status, err := decodeProcessPlatformJSON[agentos.GovernedActionStatus]("AgentOSActionRepo - ListActionsApprovalExpired status", row.StatusJson)
		if err != nil {
			return agentosaction.ExpiredApproval{}, err
		}

		return agentosaction.ExpiredApproval{Spec: spec, Status: status}, nil
	})
}

// actionExpirySweepLimit bounds one sweep batch: expiry runs repeatedly, so a
// bound keeps each pass short instead of holding a long cross-tenant query.

const actionExpirySweepLimit = 500

// ExpireApproval cancels one expired action conditionally. The transition is
// claimed under its stable key first, then applied only while the action
// still waits for approval past its deadline; a claim whose precondition
// vanished rolls back with the transaction, so a concurrent human decision
// always wins and reports applied=false here.
func (r *AgentOSActionRepo) ExpireApproval(
	ctx context.Context,
	spec *agentos.GovernedActionSpec,
	expected, status *agentos.GovernedActionStatus,
	idempotencyKey string,
) (agentos.GovernedActionStatus, bool, error) {
	if err := agentosaction.ValidateActionStatusTransitionInput(expected, status, idempotencyKey); err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	if spec == nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("%w: expiry spec is required", agentoscore.ErrInvalidGovernedAction)
	}

	scope := r.table.statusScope(status, idempotencyKey)

	statusJSON, err := marshalProcessPlatformJSON("AgentOSActionRepo - ExpireApproval", status)
	if err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("AgentOSActionRepo - ExpireApproval - begin: %w", err)
	}

	defer func() {
		errcheckIgnore(tx.Rollback(ctx))
	}()

	claimed, claimedStatus, err := claimPlatformStatus(ctx, r.table.withTx(tx), "AgentOSActionRepo - ExpireApproval", scope, statusJSON)
	if err != nil {
		return agentos.GovernedActionStatus{}, false, err
	}

	if !claimed {
		// A prior sweep applied this expiry under the same key: its stored
		// status is the answer.
		return claimedStatus, true, nil
	}

	applied, err := r.expireApprovalCAS(ctx, tx, scope, expected, status, statusJSON)
	if err != nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("AgentOSActionRepo - ExpireApproval - update: %w", err)
	}

	if applied == 0 {
		// The precondition no longer held — a human decision landed first.
		// Rolling back discards the claim so a later sweep can retry cleanly.
		return agentos.GovernedActionStatus{}, false, nil
	}

	if err := tx.Commit(ctx); err != nil {
		return agentos.GovernedActionStatus{}, false, fmt.Errorf("AgentOSActionRepo - ExpireApproval - commit: %w", err)
	}

	return normalizePostgresActionStatus(spec, status), true, nil
}

// actionListParams turns a scope into the generated list bindings: every
// optional filter is empty-string-means-absent, and a non-positive limit
// binds NULL, which LIMIT reads as ALL.
func actionListParams(scope *agentos.ActionScope) sqlcgen.ListGovernedActionsParams {
	return sqlcgen.ListGovernedActionsParams{
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		ProcessID:      scope.ProcessID,
		ResourceKind:   string(scope.Resource.Kind),
		ResourceID:     scope.Resource.ResourceID,
		Kind:           string(scope.Kind),
		LifecycleState: scope.LifecycleState,
		RowLimit:       optionalInt8(scope.Limit),
	}
}

func normalizePostgresActionStatus(spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus) agentos.GovernedActionStatus {
	normalized := *status
	normalized.ActionID = spec.ActionID
	normalized.AccountID = spec.AccountID
	normalized.ProjectID = spec.ProjectID
	normalized.ProcessID = spec.ProcessID
	normalized.Resource = spec.Resource
	normalized.Kind = spec.Kind

	return normalized
}

var _ agentosaction.Store = (*AgentOSActionRepo)(nil)

func (r *AgentOSActionRepo) expireApprovalCAS(ctx context.Context, tx pgx.Tx, scope platformScope, expected, status *agentos.GovernedActionStatus, statusJSON []byte) (int64, error) {
	expectedJSON, err := marshalProcessPlatformJSON("action expiry expected", expected)
	if err != nil {
		return 0, err
	}

	return r.table.queries.WithTx(tx).ExpireGovernedApproval(ctx, sqlcgen.ExpireGovernedApprovalParams{
		ActionID: scope.RecordID, AccountID: scope.AccountID, ProjectID: scope.ProjectID, ExpectedStatus: expectedJSON,
		LifecycleState: status.LifecycleState, StatusJson: statusJSON, UpdatedAt: status.UpdatedAt,
	})
}
