package persistent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/jackc/pgx/v5"
)

// RecordAudit persists an audit record for a plan, returning the stored record and whether it was newly created.
func (r *AgentOSPlanRepo) RecordAudit(ctx context.Context, record *agentosplan.AuditRecord) (agentosplan.AuditRecord, bool, error) {
	ref, scope, err := r.prepareAuditRecord(ctx, record)
	if err != nil {
		return agentosplan.AuditRecord{}, false, err
	}

	existing, exists, err := r.existingAuditRecord(ctx, ref, record)
	if err != nil || exists {
		return existing, false, err
	}

	if err := r.validateAuditOwnership(ctx, record, scope); err != nil {
		return agentosplan.AuditRecord{}, false, err
	}

	setAuditRecordDefaults(record, ref)

	stored, err := r.insertAuditRecord(ctx, record, ref)
	if err != nil {
		return agentosplan.AuditRecord{}, false, err
	}

	return stored, true, nil
}

func (r *AgentOSPlanRepo) prepareAuditRecord(ctx context.Context, record *agentosplan.AuditRecord) (agentosplan.AuditRef, planTenantScope, error) {
	if record.PlanID == "" {
		return agentosplan.AuditRef{}, planTenantScope{}, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if record.Action == "" {
		return agentosplan.AuditRef{}, planTenantScope{}, fmt.Errorf("%w: audit action is required", agentoscore.ErrInvalidRunPlan)
	}

	if record.IdempotencyKey == "" {
		return agentosplan.AuditRef{}, planTenantScope{}, fmt.Errorf("%w: audit idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	scope, exists, err := planTenantScopeByPlanID(ctx, r.queries, record.PlanID)
	if err != nil {
		return agentosplan.AuditRef{}, planTenantScope{}, err
	}

	if !exists {
		return agentosplan.AuditRef{}, planTenantScope{}, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, record.PlanID)
	}

	record.AccountID = scope.AccountID
	record.ProjectID = scope.ProjectID

	return agentosplan.AuditRefFromRecord(record), scope, nil
}

func (r *AgentOSPlanRepo) existingAuditRecord(ctx context.Context, ref agentosplan.AuditRef, record *agentosplan.AuditRecord) (agentosplan.AuditRecord, bool, error) {
	existing, exists, err := r.GetAuditRecord(ctx, ref)
	if err != nil || !exists {
		return agentosplan.AuditRecord{}, false, err
	}

	if err := agentosplan.ValidateAuditIdempotency(&existing, record); err != nil {
		return agentosplan.AuditRecord{}, false, err
	}

	return existing, true, nil
}

func setAuditRecordDefaults(record *agentosplan.AuditRecord, ref agentosplan.AuditRef) {
	if record.AuditID == "" {
		record.AuditID = agentosplan.AuditIDFromRef(ref)
	}

	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}

	if record.Payload == nil {
		record.Payload = map[string]any{}
	}
}

func (r *AgentOSPlanRepo) insertAuditRecord(ctx context.Context, record *agentosplan.AuditRecord, ref agentosplan.AuditRef) (agentosplan.AuditRecord, error) {
	// Stored and hashed in the same canonical form, so the verifier hashes
	// exactly what the writer hashed after jsonb has had its way with it.
	payloadJSON, err := canonicalAuditPayload(record.Payload)
	if err != nil {
		return agentosplan.AuditRecord{}, fmt.Errorf("AgentOSPlanRepo - RecordAudit - marshal payload: %w", err)
	}

	// The row is appended to its tenant's hash chain, in the same transaction
	// that reads the predecessor: an audit row written outside the chain would
	// be an audit row that cannot be proven unedited.
	err = r.insertAuditRecordChained(ctx, record, payloadJSON)
	if err != nil {
		return resolveUniqueInsertConflict(
			err,
			"AgentOSPlanRepo - RecordAudit - insert",
			func() (agentosplan.AuditRecord, bool, error) { return r.GetAuditRecord(ctx, ref) },
			func(existing *agentosplan.AuditRecord) error {
				return agentosplan.ValidateAuditIdempotency(existing, record)
			},
		)
	}

	stored, exists, err := r.GetAuditRecord(ctx, ref)
	if err != nil {
		return agentosplan.AuditRecord{}, err
	}

	if !exists {
		return agentosplan.AuditRecord{}, fmt.Errorf(
			"AgentOSPlanRepo - RecordAudit - insert: %w",
			errInsertedAuditRecordNotFound,
		)
	}

	return stored, nil
}

func resolveUniqueInsertConflict[T any](err error, operation string, lookup func() (T, bool, error), validate func(*T) error) (T, error) {
	var zero T

	if !isPostgresUniqueViolation(err) {
		return zero, fmt.Errorf("%s: %w", operation, err)
	}

	existing, exists, lookupErr := lookup()
	if lookupErr != nil {
		return zero, lookupErr
	}

	if !exists {
		return zero, fmt.Errorf("%s: %w", operation, err)
	}

	if err := validate(&existing); err != nil {
		return zero, err
	}

	return existing, nil
}

// GetAuditRecord loads the audit record identified by the given reference.
func (r *AgentOSPlanRepo) GetAuditRecord(ctx context.Context, ref agentosplan.AuditRef) (agentosplan.AuditRecord, bool, error) {
	if err := agentosplan.ValidateAuditRef(ref); err != nil {
		return agentosplan.AuditRecord{}, false, err
	}

	row, err := r.queries.GetAuditRecord(ctx, sqlcgen.GetAuditRecordParams{
		PlanID:         ref.PlanID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		IdempotencyKey: ref.IdempotencyKey,
	})

	return getRecord("AgentOSPlanRepo - GetAuditRecord - query", row, err, planAuditRecordFromGetRow)
}

// ListAuditRecords returns audit records matching the given plan audit scope.
func (r *AgentOSPlanRepo) ListAuditRecords(ctx context.Context, scope *agentos.PlanAuditScope) ([]agentos.PlanAuditRecord, error) {
	if err := agentosplan.ValidatePlanAuditScope(scope); err != nil {
		return nil, err
	}

	spec, _, exists, err := r.GetPlan(ctx, scope.PlanID)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, scope.PlanID)
	}

	if err := agentosplan.ValidatePlanTenantAccess(agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}, &spec); err != nil {
		return nil, err
	}

	rows, err := r.queries.ListAuditRecords(ctx, sqlcgen.ListAuditRecordsParams{
		PlanID:    scope.PlanID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
		NodeID:    scope.NodeID,
		RunID:     scope.RunID,
		Action:    string(scope.Action),
		RowLimit:  optionalInt8(scope.Limit),
	})

	return listRecords("AgentOSPlanRepo - ListAuditRecords", rows, err, planAuditRecordFromListRow)
}

// planAuditRecordFields is the one projection every audit_logs query returns,
// so every row mapper shapes it through this single constructor.
type planAuditRecordFields struct {
	AuditID        string
	PlanID         string
	AccountID      string
	ProjectID      string
	RunID          string
	NodeID         string
	ActorID        string
	Action         string
	IdempotencyKey string
	Payload        []byte
	CreatedAt      time.Time
}

func planAuditRecordFromGetRow(row *sqlcgen.GetAuditRecordRow) (agentosplan.AuditRecord, error) {
	return planAuditRecordFromFields("GetAuditRecord", &planAuditRecordFields{
		AuditID: row.AuditID, PlanID: row.PlanID, AccountID: row.AccountID, ProjectID: row.ProjectID,
		RunID: row.RunID, NodeID: row.NodeID, ActorID: row.ActorID, Action: row.Action,
		IdempotencyKey: row.IdempotencyKey, Payload: row.PayloadJson, CreatedAt: row.CreatedAt,
	})
}

func planAuditRecordFromListRow(row *sqlcgen.ListAuditRecordsRow) (agentos.PlanAuditRecord, error) {
	record, err := planAuditRecordFromFields("scanPlanAuditRecord", &planAuditRecordFields{
		AuditID: row.AuditID, PlanID: row.PlanID, AccountID: row.AccountID, ProjectID: row.ProjectID,
		RunID: row.RunID, NodeID: row.NodeID, ActorID: row.ActorID, Action: row.Action,
		IdempotencyKey: row.IdempotencyKey, Payload: row.PayloadJson, CreatedAt: row.CreatedAt,
	})
	if err != nil {
		return agentos.PlanAuditRecord{}, err
	}

	return agentos.PlanAuditRecord{
		AuditID:        record.AuditID,
		PlanID:         record.PlanID,
		AccountID:      record.AccountID,
		ProjectID:      record.ProjectID,
		RunID:          record.RunID,
		NodeID:         record.NodeID,
		ActorID:        record.ActorID,
		Action:         agentos.PlanAuditAction(record.Action),
		IdempotencyKey: record.IdempotencyKey,
		Payload:        record.Payload,
		CreatedAt:      record.CreatedAt,
	}, nil
}

func planAuditRecordFromFields(name string, fields *planAuditRecordFields) (agentosplan.AuditRecord, error) {
	record := agentosplan.AuditRecord{
		AuditID:        fields.AuditID,
		PlanID:         fields.PlanID,
		AccountID:      fields.AccountID,
		ProjectID:      fields.ProjectID,
		RunID:          fields.RunID,
		NodeID:         fields.NodeID,
		ActorID:        fields.ActorID,
		Action:         agentosplan.AuditAction(fields.Action),
		IdempotencyKey: fields.IdempotencyKey,
		CreatedAt:      fields.CreatedAt,
	}

	if len(fields.Payload) > 0 {
		if err := json.Unmarshal(fields.Payload, &record.Payload); err != nil {
			return agentosplan.AuditRecord{}, fmt.Errorf("AgentOSPlanRepo - %s - decode payload: %w", name, err)
		}
	}

	return record, nil
}

func (r *AgentOSPlanRepo) validateAuditOwnership(ctx context.Context, record *agentosplan.AuditRecord, scope planTenantScope) error {
	if err := agentosplan.ValidateAuditNodeRunPair(record); err != nil {
		return err
	}

	if record.NodeID == "" {
		return nil
	}

	owner, err := r.queries.GetPlanNodeRunOwnership(ctx, sqlcgen.GetPlanNodeRunOwnershipParams{
		PlanID:    record.PlanID,
		NodeID:    record.NodeID,
		RunID:     record.RunID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
	})
	if missingRow(err) {
		return fmt.Errorf("%w: audit node %q is not durable", agentoscore.ErrInvalidRunPlan, record.NodeID)
	}

	if err != nil {
		return fmt.Errorf("AgentOSPlanRepo - validateAuditOwnership - query: %w", err)
	}

	if owner.NodeRunID != record.RunID {
		return fmt.Errorf("%w: audit node %q has durable run id %q, got %q", agentoscore.ErrInvalidRunPlan, record.NodeID, owner.NodeRunID, record.RunID)
	}

	if !owner.OwnedRunID.Valid || owner.OwnedRunID.String == "" {
		return fmt.Errorf("%w: %s", agentoscore.ErrRunRouteNotFound, record.RunID)
	}

	return nil
}

// RecordPlanCommand persists a plan command, returning the stored record and whether it was newly created.
func (r *AgentOSPlanRepo) RecordPlanCommand(ctx context.Context, command *agentosplan.PlanCommandRecord) (agentosplan.PlanCommandRecord, bool, error) {
	ref, err := r.preparePlanCommandRecord(ctx, command)
	if err != nil {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	existing, exists, err := r.existingPlanCommand(ctx, ref, command)
	if err != nil || exists {
		return existing, false, err
	}

	if err := setPlanCommandRecordDefaults(command, ref); err != nil {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	stored, err := r.insertPlanCommand(ctx, command, ref)
	if err != nil {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	return stored, true, nil
}

func (r *AgentOSPlanRepo) preparePlanCommandRecord(ctx context.Context, command *agentosplan.PlanCommandRecord) (agentosplan.PlanCommandRef, error) {
	if command.PlanID == "" {
		return agentosplan.PlanCommandRef{}, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if command.Action == "" {
		return agentosplan.PlanCommandRef{}, fmt.Errorf("%w: command action is required", agentoscore.ErrInvalidRunPlan)
	}

	if command.IdempotencyKey == "" {
		return agentosplan.PlanCommandRef{}, fmt.Errorf("%w: command idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	scope, exists, err := planTenantScopeByPlanID(ctx, r.queries, command.PlanID)
	if err != nil {
		return agentosplan.PlanCommandRef{}, err
	}

	if !exists {
		return agentosplan.PlanCommandRef{}, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, command.PlanID)
	}

	command.AccountID = scope.AccountID
	command.ProjectID = scope.ProjectID

	return agentosplan.PlanCommandRefFromRecord(command), nil
}

func (r *AgentOSPlanRepo) existingPlanCommand(ctx context.Context, ref agentosplan.PlanCommandRef, command *agentosplan.PlanCommandRecord) (agentosplan.PlanCommandRecord, bool, error) {
	existing, exists, err := r.GetPlanCommand(ctx, ref)
	if err != nil || !exists {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	if err := agentosplan.ValidatePlanCommandIdempotency(&existing, command); err != nil {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	return existing, true, nil
}

func setPlanCommandRecordDefaults(command *agentosplan.PlanCommandRecord, ref agentosplan.PlanCommandRef) error {
	if command.CommandID == "" {
		command.CommandID = agentosplan.PlanCommandIDFromRef(ref)
	}

	status, err := agentosplan.NormalizeNewPlanCommandStatus(command.Status)
	if err != nil {
		return err
	}

	command.Status = status
	if command.CreatedAt.IsZero() {
		command.CreatedAt = time.Now().UTC()
	}

	if command.UpdatedAt.IsZero() {
		command.UpdatedAt = command.CreatedAt
	}

	if command.Payload == nil {
		command.Payload = map[string]any{}
	}

	return nil
}

func (r *AgentOSPlanRepo) insertPlanCommand(ctx context.Context, command *agentosplan.PlanCommandRecord, ref agentosplan.PlanCommandRef) (agentosplan.PlanCommandRecord, error) {
	payloadJSON, err := json.Marshal(command.Payload)
	if err != nil {
		return agentosplan.PlanCommandRecord{}, fmt.Errorf("AgentOSPlanRepo - RecordPlanCommand - marshal payload: %w", err)
	}

	err = r.queries.InsertPlanCommand(ctx, sqlcgen.InsertPlanCommandParams{
		CommandID:      command.CommandID,
		PlanID:         command.PlanID,
		ActorID:        command.ActorID,
		Action:         string(command.Action),
		IdempotencyKey: command.IdempotencyKey,
		PayloadJson:    payloadJSON,
		Status:         string(command.Status),
		FailureReason:  command.FailureReason,
		CreatedAt:      command.CreatedAt,
		UpdatedAt:      command.UpdatedAt,
		AccountID:      command.AccountID,
		ProjectID:      command.ProjectID,
	})
	if err != nil {
		return resolveUniqueInsertConflict(
			err,
			"AgentOSPlanRepo - RecordPlanCommand - insert",
			func() (agentosplan.PlanCommandRecord, bool, error) { return r.GetPlanCommand(ctx, ref) },
			func(existing *agentosplan.PlanCommandRecord) error {
				return agentosplan.ValidatePlanCommandIdempotency(existing, command)
			},
		)
	}

	return *command, nil
}

// GetPlanCommand loads the plan command identified by the given reference.
func (r *AgentOSPlanRepo) GetPlanCommand(ctx context.Context, ref agentosplan.PlanCommandRef) (agentosplan.PlanCommandRecord, bool, error) {
	if err := agentosplan.ValidatePlanCommandRef(ref); err != nil {
		return agentosplan.PlanCommandRecord{}, false, err
	}

	row, err := r.queries.GetPlanCommand(ctx, sqlcgen.GetPlanCommandParams{
		PlanID:         ref.PlanID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		IdempotencyKey: ref.IdempotencyKey,
	})

	return getRecord("AgentOSPlanRepo - scanPlanCommand", row, err, planCommandRecordFromRow)
}

// ListRecoverablePlanCommands returns plan commands in recoverable states matching the given scope.
func (r *AgentOSPlanRepo) ListRecoverablePlanCommands(ctx context.Context, scope *agentosplan.PlanCommandScope) ([]agentosplan.PlanCommandRecord, error) {
	statuses, err := agentosplan.RecoverablePlanCommandStatuses(scope)
	if err != nil {
		return nil, err
	}

	statusValues := make([]string, 0, len(statuses))
	for i := range statuses {
		statusValues = append(statusValues, string(statuses[i]))
	}

	rows, err := r.queries.ListRecoverablePlanCommands(ctx, sqlcgen.ListRecoverablePlanCommandsParams{
		Statuses:  statusValues,
		PlanID:    scope.PlanID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
		Action:    string(scope.Action),
		RowLimit:  optionalInt8(scope.Limit),
	})

	return listRecords("AgentOSPlanRepo - ListRecoverablePlanCommands", rows, err, planCommandRecordFromRow)
}

// planCommandRecordFromRow maps the one plan_commands projection every command
// statement returns onto the domain record.
func planCommandRecordFromRow(row *sqlcgen.PlanCommand) (agentosplan.PlanCommandRecord, error) {
	command := agentosplan.PlanCommandRecord{
		CommandID:      row.CommandID,
		PlanID:         row.PlanID,
		AccountID:      row.AccountID,
		ProjectID:      row.ProjectID,
		ActorID:        row.ActorID,
		Action:         agentosplan.AuditAction(row.Action),
		IdempotencyKey: row.IdempotencyKey,
		Status:         agentosplan.PlanCommandStatus(row.Status),
		FailureReason:  row.FailureReason,
		CreatedAt:      row.CreatedAt,
		UpdatedAt:      row.UpdatedAt,
	}

	if len(row.PayloadJson) > 0 {
		if err := json.Unmarshal(row.PayloadJson, &command.Payload); err != nil {
			return agentosplan.PlanCommandRecord{}, fmt.Errorf("AgentOSPlanRepo - scanPlanCommand - decode payload: %w", err)
		}
	}

	return command, nil
}

// MarkPlanCommandDelivered transitions a plan command to the delivered state.
func (r *AgentOSPlanRepo) MarkPlanCommandDelivered(ctx context.Context, ref agentosplan.PlanCommandRef) (agentosplan.PlanCommandRecord, error) {
	return r.updatePlanCommandStatus(ctx, ref, agentosplan.PlanCommandDelivered, "")
}

// MarkPlanCommandFailed transitions a plan command to the failed state with the given reason.
func (r *AgentOSPlanRepo) MarkPlanCommandFailed(ctx context.Context, ref agentosplan.PlanCommandRef, reason string) (agentosplan.PlanCommandRecord, error) {
	return r.updatePlanCommandStatus(ctx, ref, agentosplan.PlanCommandFailed, reason)
}

func (r *AgentOSPlanRepo) updatePlanCommandStatus(ctx context.Context, ref agentosplan.PlanCommandRef, status agentosplan.PlanCommandStatus, reason string) (agentosplan.PlanCommandRecord, error) {
	if err := agentosplan.ValidatePlanCommandRef(ref); err != nil {
		return agentosplan.PlanCommandRecord{}, err
	}

	command, exists, err := r.GetPlanCommand(ctx, ref)
	if err != nil {
		return agentosplan.PlanCommandRecord{}, err
	}

	if !exists {
		return agentosplan.PlanCommandRecord{}, fmt.Errorf("%w: command %q", agentoscore.ErrInvalidRunPlan, ref.IdempotencyKey)
	}

	if err := agentosplan.ValidatePlanCommandStatusTransition(command.Status, status); err != nil {
		return agentosplan.PlanCommandRecord{}, err
	}

	if status == agentosplan.PlanCommandDelivered {
		if err := r.validatePlanCommandDeliveredAudit(ctx, &command); err != nil {
			return agentosplan.PlanCommandRecord{}, err
		}
	}

	priorStatus := command.Status
	command.Status = status
	command.FailureReason = reason
	command.UpdatedAt = time.Now().UTC()

	row, err := r.queries.UpdatePlanCommandStatus(ctx, sqlcgen.UpdatePlanCommandStatusParams{
		Status:         string(command.Status),
		FailureReason:  command.FailureReason,
		UpdatedAt:      command.UpdatedAt,
		PlanID:         ref.PlanID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		IdempotencyKey: ref.IdempotencyKey,
		ExpectedStatus: string(priorStatus),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return agentosplan.PlanCommandRecord{}, fmt.Errorf("%w: concurrent plan command status change for %q", agentoscore.ErrInvalidRunPlan, ref.IdempotencyKey)
		}

		return agentosplan.PlanCommandRecord{}, fmt.Errorf("AgentOSPlanRepo - scanPlanCommand: %w", err)
	}

	return planCommandRecordFromRow(&row)
}

func (r *AgentOSPlanRepo) validatePlanCommandDeliveredAudit(ctx context.Context, command *agentosplan.PlanCommandRecord) error {
	commandAudit := agentosplan.AuditRecordFromPlanCommand(command)
	ref := agentosplan.AuditRefFromRecord(&commandAudit)

	audit, exists, err := r.GetAuditRecord(ctx, ref)
	if err != nil {
		return err
	}

	if !exists {
		return fmt.Errorf("%w: delivered command requires durable audit %q", agentoscore.ErrInvalidRunPlan, command.IdempotencyKey)
	}

	return agentosplan.ValidatePlanCommandDeliveredAudit(command, &audit)
}

var (
	_ agentosplan.PlanIndex                 = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanRefStore              = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanTransitionStore       = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanStateStore            = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanEventStore            = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanMetricCheckpointStore = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanMetricsSink           = (*AgentOSPlanRepo)(nil)
	_ agentosplan.PlanCommandStore          = (*AgentOSPlanRepo)(nil)
	_ agentosplan.AuditStore                = (*AgentOSPlanRepo)(nil)
)
