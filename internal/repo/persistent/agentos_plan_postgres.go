package persistent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/jackc/pgx/v5"
)

var errInsertedAuditRecordNotFound = errors.New("inserted audit record not found")

// errcheckIgnore is a helper for intentional error discards.
func errcheckIgnore(_ error) {}

// AgentOSPlanRepo persists RunPlan aggregate state and durable plan events.
// Plan, plan node, plan event, audit, command and metric statements and
// bindings come from queries/plan.sql; this file owns the
// create/append/transition/claim protocols around them.
type AgentOSPlanRepo struct {
	*postgres.Postgres

	queries *sqlcgen.Queries
}

// NewAgentOSPlanRepo creates a Postgres-backed RunPlan repository.
func NewAgentOSPlanRepo(pg *postgres.Postgres) *AgentOSPlanRepo {
	return &AgentOSPlanRepo{Postgres: pg, queries: sqlcgen.New(pg.Pool)}
}

// CreatePlan persists a new RunPlan from its spec and status, returning the stored status and whether the plan was newly created.
func (r *AgentOSPlanRepo) CreatePlan(ctx context.Context, spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus) (agentos.RunPlanStatus, bool, error) {
	if spec.PlanID == "" {
		return agentos.RunPlanStatus{}, false, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if spec.IdempotencyKey == "" {
		return agentos.RunPlanStatus{}, false, fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	normalizedStatus := *status
	if normalizedStatus.PlanID == "" {
		normalizedStatus.PlanID = spec.PlanID
	}

	existing, exists, err := r.existingPlanForCreate(ctx, spec)
	if err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	if exists {
		return existing, false, nil
	}

	createdStatus, err := r.createPlanState(ctx, &agentosplan.PlanStateSnapshot{
		Spec:   *spec,
		Status: normalizedStatus,
	})
	if err != nil {
		existing, lookupErr := r.resolvePlanCreateConflict(ctx, spec, err)
		if lookupErr != nil {
			return agentos.RunPlanStatus{}, false, lookupErr
		}

		if existing != nil {
			return *existing, false, nil
		}

		return agentos.RunPlanStatus{}, false, err
	}

	return createdStatus, true, nil
}

func (r *AgentOSPlanRepo) existingPlanForCreate(ctx context.Context, spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, bool, error) {
	existingSpec, existing, exists, err := r.planByIdempotencyKey(ctx, spec.AccountID, spec.ProjectID, spec.IdempotencyKey)
	if err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	if exists {
		return existing, true, agentosplan.ValidatePlanStartIdempotency(&existingSpec, spec)
	}

	existingSpec, existing, exists, err = r.GetPlan(ctx, spec.PlanID)
	if err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	if exists {
		return existing, true, agentosplan.ValidatePlanStartIdempotency(&existingSpec, spec)
	}

	return agentos.RunPlanStatus{}, false, nil
}

func (r *AgentOSPlanRepo) resolvePlanCreateConflict(ctx context.Context, spec *agentos.RunPlanSpec, err error) (*agentos.RunPlanStatus, error) {
	if !isPostgresUniqueViolation(err) {
		return nil, nil
	}

	existingSpec, existing, exists, lookupErr := r.planByIdempotencyKey(ctx, spec.AccountID, spec.ProjectID, spec.IdempotencyKey)
	if lookupErr != nil {
		return nil, lookupErr
	}

	if !exists {
		return nil, nil
	}

	if validateErr := agentosplan.ValidatePlanStartIdempotency(&existingSpec, spec); validateErr != nil {
		return nil, validateErr
	}

	return &existing, nil
}

func (r *AgentOSPlanRepo) createPlanState(ctx context.Context, snapshot *agentosplan.PlanStateSnapshot) (agentos.RunPlanStatus, error) {
	normalized, err := normalizePlanStateSnapshotForPostgres(snapshot)
	if err != nil {
		return agentos.RunPlanStatus{}, err
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return agentos.RunPlanStatus{}, fmt.Errorf("AgentOSPlanRepo - createPlanState - begin: %w", err)
	}

	defer func() {
		errcheckIgnore(tx.Rollback(ctx))
	}()

	if err := r.savePlanStateWithTx(ctx, tx, &normalized, planStateSaveCreateOrUpdate); err != nil {
		return agentos.RunPlanStatus{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return agentos.RunPlanStatus{}, fmt.Errorf("AgentOSPlanRepo - createPlanState - commit: %w", err)
	}

	return normalized.Status, nil
}

// GetPlan loads the spec and status of the plan with the given ID.
func (r *AgentOSPlanRepo) GetPlan(ctx context.Context, planID string) (agentos.RunPlanSpec, agentos.RunPlanStatus, bool, error) {
	snapshot, exists, err := r.LoadPlanState(ctx, planID)
	if err != nil || !exists {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, exists, err
	}

	return snapshot.Spec, snapshot.Status, true, nil
}

// GetPlanByRef loads a plan's spec and status within the given tenant-scoped reference.
func (r *AgentOSPlanRepo) GetPlanByRef(ctx context.Context, ref agentos.PlanRef) (agentos.RunPlanSpec, agentos.RunPlanStatus, bool, error) {
	if err := agentosplan.ValidatePlanRef(ref); err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	row, err := r.queries.GetPlanStateByRef(ctx, sqlcgen.GetPlanStateByRefParams{
		PlanID:    ref.PlanID,
		AccountID: ref.AccountID,
		ProjectID: ref.ProjectID,
	})
	if missingRow(err) {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, nil
	}

	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, fmt.Errorf("AgentOSPlanRepo - GetPlanByRef - query: %w", err)
	}

	snapshot, err := r.planStateFromDocuments(ctx, "AgentOSPlanRepo - GetPlanByRef", row.SpecJson, row.StatusJson)
	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	if err := agentosplan.ValidatePlanTenantAccess(ref, &snapshot.Spec); err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	return snapshot.Spec, snapshot.Status, true, nil
}

// ListPlanRefs returns plan references matching the given scope filters.
func (r *AgentOSPlanRepo) ListPlanRefs(ctx context.Context, scope *agentosplan.PlanRefScope) ([]agentos.PlanRef, error) {
	if scope.Limit < 0 {
		return nil, fmt.Errorf("%w: plan ref limit must be non-negative", agentoscore.ErrInvalidPlanScope)
	}

	if slices.Contains(scope.LifecycleStates, "") {
		return nil, fmt.Errorf("%w: lifecycle state is required", agentoscore.ErrInvalidPlanScope)
	}

	rows, err := r.queries.ListPlanRefs(ctx, sqlcgen.ListPlanRefsParams{
		AccountID:       scope.AccountID,
		ProjectID:       scope.ProjectID,
		LifecycleStates: scope.LifecycleStates,
		UpdatedAfter:    optionalTimestamptz(scope.UpdatedAfter),
		RowLimit:        optionalInt8(scope.Limit),
	})

	return listRecords("AgentOSPlanRepo - ListPlanRefs", rows, err, func(row *sqlcgen.ListPlanRefsRow) (agentos.PlanRef, error) {
		return agentos.PlanRef{PlanID: row.PlanID, AccountID: row.AccountID, ProjectID: row.ProjectID}, nil
	})
}

// SavePlanState persists a full plan state snapshot, upserting the plan row and its node statuses.
func (r *AgentOSPlanRepo) SavePlanState(ctx context.Context, snapshot *agentosplan.PlanStateSnapshot) error {
	normalized, err := normalizePlanStateSnapshotForPostgres(snapshot)
	if err != nil {
		return err
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - SavePlanState - begin: %w", err)
	}

	defer func() {
		errcheckIgnore(tx.Rollback(ctx))
	}()

	if err := r.savePlanStateWithTx(ctx, tx, &normalized, planStateSaveUpdateOnly); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("AgentOSPlanRepo - SavePlanState - commit: %w", err)
	}

	return nil
}

func normalizePlanStateSnapshotForPostgres(snapshot *agentosplan.PlanStateSnapshot) (agentosplan.PlanStateSnapshot, error) {
	if err := agentosplan.ValidateRunPlanScope(&snapshot.Spec); err != nil {
		return agentosplan.PlanStateSnapshot{}, err
	}

	normalized := *snapshot
	if snapshot.Spec.IdempotencyKey == "" {
		return agentosplan.PlanStateSnapshot{}, fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	normalized.Spec.RequestedAt = agentosplan.NormalizeDurableTimestamp(normalized.Spec.RequestedAt)
	if normalized.Status.PlanID == "" {
		normalized.Status.PlanID = normalized.Spec.PlanID
	}

	if normalized.Status.LifecycleState == "" {
		normalized.Status.LifecycleState = agentos.PlanLifecyclePending
	}

	if normalized.Status.UpdatedAt.IsZero() {
		normalized.Status.UpdatedAt = time.Now().UTC()
	}

	state, err := agentosplan.NewStateFromStatus(&normalized.Spec, &normalized.Status)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, err
	}

	normalized.Status = state.Status

	return normalized, nil
}

type planStateSaveMode uint8

const (
	planStateSaveUpdateOnly planStateSaveMode = iota
	planStateSaveCreateOrUpdate
)

func (r *AgentOSPlanRepo) savePlanStateWithTx(ctx context.Context, tx pgx.Tx, snapshot *agentosplan.PlanStateSnapshot, mode planStateSaveMode) error {
	specJSON, err := marshalProcessPlatformJSON("AgentOSPlanRepo - SavePlanState spec", snapshot.Spec)
	if err != nil {
		return err
	}

	statusJSON, err := marshalProcessPlatformJSON("AgentOSPlanRepo - SavePlanState status", snapshot.Status)
	if err != nil {
		return err
	}

	queries := r.queries.WithTx(tx)

	existingSpec, exists, err := r.planSpecForUpdate(ctx, queries, snapshot.Spec.PlanID)
	if err != nil {
		return err
	}

	var existingTarget *agentos.RunPlanSpec
	if exists {
		existingTarget = &existingSpec
	}

	if err := validatePlanStateSaveTarget(existingTarget, &snapshot.Spec, mode); err != nil {
		return err
	}

	if err := queries.UpsertPlan(ctx, sqlcgen.UpsertPlanParams{
		PlanID:         snapshot.Spec.PlanID,
		ThreadID:       snapshot.Spec.ThreadID,
		AccountID:      snapshot.Spec.AccountID,
		ProjectID:      snapshot.Spec.ProjectID,
		IdempotencyKey: snapshot.Spec.IdempotencyKey,
		LifecycleState: snapshot.Status.LifecycleState,
		Reason:         snapshot.Status.Reason,
		SpecJson:       specJSON,
		StatusJson:     statusJSON,
		RequestedAt:    optionalTimestamptz(snapshot.Spec.RequestedAt),
	}); err != nil {
		return fmt.Errorf("AgentOSPlanRepo - SavePlanState - plan exec: %w", err)
	}

	capabilityByNode := r.buildNodeCapabilityMap(snapshot.Spec.Nodes)
	for i := range snapshot.Status.Nodes {
		node := &snapshot.Status.Nodes[i]
		if err := r.upsertPlanNode(ctx, queries, snapshot.Spec.PlanID, snapshot.Spec.AccountID, capabilityByNode[node.NodeID], node); err != nil {
			return err
		}
	}

	return r.deleteStalePlanNodes(ctx, queries, snapshot.Spec.PlanID, snapshot.Status.Nodes)
}

func validatePlanStateSaveTarget(existingSpec, spec *agentos.RunPlanSpec, mode planStateSaveMode) error {
	if existingSpec != nil {
		return agentosplan.ValidatePlanStateIdentity(existingSpec, spec)
	}

	if mode == planStateSaveUpdateOnly {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, spec.PlanID)
	}

	return nil
}

func (r *AgentOSPlanRepo) buildNodeCapabilityMap(nodes []agentos.PlanNodeSpec) map[string]string {
	capabilityByNode := make(map[string]string, len(nodes))
	for i := range nodes {
		node := &nodes[i]
		capabilityByNode[node.NodeID] = node.Capability
	}

	return capabilityByNode
}

func (r *AgentOSPlanRepo) planSpecForUpdate(ctx context.Context, queries *sqlcgen.Queries, planID string) (agentos.RunPlanSpec, bool, error) {
	specJSON, err := queries.GetPlanSpecForUpdate(ctx, planID)

	return getJSONRecord[agentos.RunPlanSpec]("AgentOSPlanRepo - planSpecForUpdate", specJSON, err)
}

func (r *AgentOSPlanRepo) upsertPlanNode(ctx context.Context, queries *sqlcgen.Queries, planID, accountID, capability string, node *agentos.PlanNodeStatus) error {
	statusJSON, err := marshalProcessPlatformJSON("AgentOSPlanRepo - upsertPlanNode", node)
	if err != nil {
		return err
	}

	if err := queries.UpsertPlanNode(ctx, sqlcgen.UpsertPlanNodeParams{
		PlanID:         planID,
		NodeID:         node.NodeID,
		AccountID:      accountID,
		RunID:          node.RunID,
		BackendKind:    string(node.Backend.Kind),
		BackendName:    node.Backend.Name,
		Capability:     capability,
		LifecycleState: node.LifecycleState,
		Attempts:       node.Attempts,
		Reason:         node.Reason,
		StatusJson:     statusJSON,
	}); err != nil {
		return fmt.Errorf("AgentOSPlanRepo - upsertPlanNode - exec: %w", err)
	}

	return nil
}

func (r *AgentOSPlanRepo) deleteStalePlanNodes(ctx context.Context, queries *sqlcgen.Queries, planID string, nodes []agentos.PlanNodeStatus) error {
	nodeIDs := make([]string, 0, len(nodes))
	for i := range nodes {
		node := nodes[i]
		nodeIDs = append(nodeIDs, node.NodeID)
	}

	if len(nodeIDs) == 0 {
		if err := queries.DeletePlanNodesByPlanID(ctx, planID); err != nil {
			return fmt.Errorf("AgentOSPlanRepo - deleteStalePlanNodes - delete all: %w", err)
		}

		return nil
	}

	if err := queries.DeletePlanNodesNotIn(ctx, sqlcgen.DeletePlanNodesNotInParams{
		PlanID:  planID,
		NodeIds: nodeIDs,
	}); err != nil {
		return fmt.Errorf("AgentOSPlanRepo - deleteStalePlanNodes - delete: %w", err)
	}

	return nil
}

// LoadPlanState loads the plan state snapshot for the given plan ID, including node statuses.
func (r *AgentOSPlanRepo) LoadPlanState(ctx context.Context, planID string) (agentosplan.PlanStateSnapshot, bool, error) {
	if planID == "" {
		return agentosplan.PlanStateSnapshot{}, false, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	row, err := r.queries.GetPlanStateByID(ctx, planID)
	if missingRow(err) {
		return agentosplan.PlanStateSnapshot{}, false, nil
	}

	if err != nil {
		return agentosplan.PlanStateSnapshot{}, false, fmt.Errorf("AgentOSPlanRepo - LoadPlanState - query: %w", err)
	}

	snapshot, err := r.planStateFromDocuments(ctx, "AgentOSPlanRepo - LoadPlanState", row.SpecJson, row.StatusJson)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, false, err
	}

	return snapshot, true, nil
}

// planStateFromDocuments turns a stored spec/status pair into the aggregate
// snapshot both plan lookups return, loading the node projections under it.
func (r *AgentOSPlanRepo) planStateFromDocuments(ctx context.Context, name string, specJSON, statusJSON []byte) (agentosplan.PlanStateSnapshot, error) {
	spec, status, err := planSpecStatusFromJSON(name, specJSON, statusJSON)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, err
	}

	nodes, err := r.loadPlanNodeStatuses(ctx, spec.PlanID)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, err
	}

	status.Nodes = nodes

	state, err := agentosplan.NewStateFromStatus(&spec, &status)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, err
	}

	return agentosplan.PlanStateSnapshot{
		Spec:   spec,
		Status: state.Status,
	}, nil
}

// planSpecStatusFromJSON decodes the two JSON documents a plan row carries.
func planSpecStatusFromJSON(name string, specJSON, statusJSON []byte) (agentos.RunPlanSpec, agentos.RunPlanStatus, error) {
	spec, err := decodeProcessPlatformJSON[agentos.RunPlanSpec](name+" - spec", specJSON)
	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, err
	}

	status, err := decodeProcessPlatformJSON[agentos.RunPlanStatus](name+" - status", statusJSON)
	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, err
	}

	return spec, status, nil
}

func (r *AgentOSPlanRepo) loadPlanNodeStatuses(ctx context.Context, planID string) ([]agentos.PlanNodeStatus, error) {
	rows, err := r.queries.ListPlanNodesByPlanID(ctx, planID)

	return listRecords("AgentOSPlanRepo - loadPlanNodeStatuses", rows, err, func(row *[]byte) (agentos.PlanNodeStatus, error) {
		return decodeProcessPlatformJSON[agentos.PlanNodeStatus]("AgentOSPlanRepo - loadPlanNodeStatuses - status", *row)
	})
}

func (r *AgentOSPlanRepo) planByIdempotencyKey(ctx context.Context, accountID, projectID, idempotencyKey string) (agentos.RunPlanSpec, agentos.RunPlanStatus, bool, error) {
	if idempotencyKey == "" {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	row, err := r.queries.GetPlanByIdempotencyKey(ctx, sqlcgen.GetPlanByIdempotencyKeyParams{
		AccountID:      accountID,
		ProjectID:      projectID,
		IdempotencyKey: idempotencyKey,
	})
	if missingRow(err) {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, nil
	}

	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, fmt.Errorf("AgentOSPlanRepo - planByIdempotencyKey - query: %w", err)
	}

	spec, status, err := planSpecStatusFromJSON("AgentOSPlanRepo - planByIdempotencyKey", row.SpecJson, row.StatusJson)
	if err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	return spec, status, true, nil
}

type planTenantScope struct {
	AccountID string
	ProjectID string
}

func planTenantScopeByPlanID(ctx context.Context, queries *sqlcgen.Queries, planID string) (planTenantScope, bool, error) {
	row, err := queries.GetPlanTenantScope(ctx, planID)
	if missingRow(err) {
		return planTenantScope{}, false, nil
	}

	if err != nil {
		return planTenantScope{}, false, fmt.Errorf("planTenantScopeByPlanID - query: %w", err)
	}

	return planTenantScope{AccountID: row.AccountID, ProjectID: row.ProjectID}, true, nil
}
