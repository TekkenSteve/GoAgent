package persistent

import (
	"context"
	"fmt"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/repo/persistent/sqlcgen"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
	"github.com/jackc/pgx/v5"
)

// PersistPlanTransition atomically saves the given plan state snapshot and appends its transition event idempotently.
func (r *AgentOSPlanRepo) PersistPlanTransition(ctx context.Context, snapshot *agentosplan.PlanStateSnapshot, event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	normalizedSnapshot, normalizedEvent, transitionIdentity, err := normalizePlanTransitionForPostgres(snapshot, event, idempotencyKey)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - PersistPlanTransition - begin: %w", err)
	}

	defer func() {
		errcheckIgnore(tx.Rollback(ctx))
	}()

	queries := r.queries.WithTx(tx)

	scope, planFound, err := r.lockPlanRow(ctx, queries, normalizedEvent.PlanID)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	existing, exists, err := r.existingPlanTransitionEvent(ctx, queries, scope, planFound, &normalizedEvent, idempotencyKey, transitionIdentity)
	if err != nil || exists {
		return existing, err
	}

	if err := r.savePlanStateWithTx(ctx, tx, &normalizedSnapshot, false); err != nil {
		return agentos.PlanEvent{}, err
	}

	stored, err := r.appendPlanEventWithTx(ctx, tx, &normalizedEvent, idempotencyKey, transitionIdentity)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - PersistPlanTransition - commit: %w", err)
	}

	return stored, nil
}

func normalizePlanTransitionForPostgres(snapshot *agentosplan.PlanStateSnapshot, event *agentos.PlanEvent, idempotencyKey string) (agentosplan.PlanStateSnapshot, agentos.PlanEvent, agentosplan.PlanTransitionSnapshotIdentity, error) {
	normalizedSnapshot, err := normalizePlanStateSnapshotForPostgres(snapshot)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, agentos.PlanEvent{}, agentosplan.PlanTransitionSnapshotIdentity{}, err
	}

	normalizedEvent, err := normalizePlanEventAppendForPostgres(event, idempotencyKey)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, agentos.PlanEvent{}, agentosplan.PlanTransitionSnapshotIdentity{}, err
	}

	if normalizedEvent.PlanID != normalizedSnapshot.Spec.PlanID {
		return agentosplan.PlanStateSnapshot{}, agentos.PlanEvent{}, agentosplan.PlanTransitionSnapshotIdentity{}, fmt.Errorf("%w: event plan %q does not match snapshot plan %q", agentoscore.ErrInvalidPlanEvent, normalizedEvent.PlanID, normalizedSnapshot.Spec.PlanID)
	}

	transitionIdentity, err := agentosplan.NewPlanTransitionSnapshotIdentity(&normalizedSnapshot, idempotencyKey)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, agentos.PlanEvent{}, agentosplan.PlanTransitionSnapshotIdentity{}, err
	}

	normalizedEvent, err = agentosplan.ScopePlanEventToSpec(&normalizedEvent, &normalizedSnapshot.Spec)
	if err != nil {
		return agentosplan.PlanStateSnapshot{}, agentos.PlanEvent{}, agentosplan.PlanTransitionSnapshotIdentity{}, err
	}

	return normalizedSnapshot, normalizedEvent, transitionIdentity, nil
}

func (r *AgentOSPlanRepo) existingPlanTransitionEvent(
	ctx context.Context,
	queries *sqlcgen.Queries,
	scope planTenantScope,
	planFound bool,
	event *agentos.PlanEvent,
	idempotencyKey string,
	transitionIdentity agentosplan.PlanTransitionSnapshotIdentity,
) (agentos.PlanEvent, bool, error) {
	if !planFound {
		return agentos.PlanEvent{}, false, nil
	}

	existing, exists, err := r.planEventByIdempotencyKeyWith(ctx, queries, scope, event.PlanID, idempotencyKey)
	if err != nil || !exists {
		return agentos.PlanEvent{}, false, err
	}

	err = r.validatePlanEventIdempotency(&existing.Event, existing.TransitionSnapshotDigest, event, transitionIdentity)

	return existing.Event, true, err
}

func (r *AgentOSPlanRepo) lockPlanRow(ctx context.Context, queries *sqlcgen.Queries, planID string) (planTenantScope, bool, error) {
	row, err := queries.LockPlanRow(ctx, planID)
	if missingRow(err) {
		return planTenantScope{}, false, nil
	}

	if err != nil {
		return planTenantScope{}, false, fmt.Errorf("AgentOSPlanRepo - PersistPlanTransition - lock plan: %w", err)
	}

	return planTenantScope{AccountID: row.AccountID, ProjectID: row.ProjectID}, true, nil
}

// AppendPlanEvent appends a durable plan event with a monotonically increasing sequence number.
func (r *AgentOSPlanRepo) AppendPlanEvent(ctx context.Context, event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	normalizedEvent, err := normalizePlanEventAppendForPostgres(event, idempotencyKey)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	tx, err := r.Pool.Begin(ctx)
	if err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - begin: %w", err)
	}

	defer func() {
		errcheckIgnore(tx.Rollback(ctx))
	}()

	stored, err := r.appendPlanEventWithTx(ctx, tx, &normalizedEvent, idempotencyKey, agentosplan.PlanTransitionSnapshotIdentity{})
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - commit: %w", err)
	}

	return stored, nil
}

func normalizePlanEventAppendForPostgres(event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	if event.PlanID == "" {
		return agentos.PlanEvent{}, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if idempotencyKey == "" {
		return agentos.PlanEvent{}, fmt.Errorf("%w: plan event idempotency key is required", agentoscore.ErrInvalidPlanEvent)
	}

	return agentosplan.NormalizePlanEventAppendRequest(event), nil
}

func (r *AgentOSPlanRepo) appendPlanEventWithTx(ctx context.Context, tx pgx.Tx, requestedEvent *agentos.PlanEvent, idempotencyKey string, transitionIdentity agentosplan.PlanTransitionSnapshotIdentity) (agentos.PlanEvent, error) {
	event := *requestedEvent
	queries := r.queries.WithTx(tx)

	locked, err := queries.LockPlanEventSequence(ctx, event.PlanID)
	if missingRow(err) {
		return agentos.PlanEvent{}, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, event.PlanID)
	}

	if err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - lock plan: %w", err)
	}

	scope := planTenantScope{AccountID: locked.AccountID, ProjectID: locked.ProjectID}

	spec := agentos.RunPlanSpec{
		PlanID:    event.PlanID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
	}

	event, err = agentosplan.ScopePlanEventToSpec(&event, &spec)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	existing, exists, err := r.planEventByIdempotencyKeyWith(ctx, queries, scope, event.PlanID, idempotencyKey)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if exists {
		if err := r.validatePlanEventIdempotency(&existing.Event, existing.TransitionSnapshotDigest, &event, transitionIdentity); err != nil {
			return agentos.PlanEvent{}, err
		}

		return existing.Event, nil
	}

	stored, err := r.buildAndInsertPlanEvent(ctx, queries, &event, locked.EventSequence, scope, idempotencyKey, transitionIdentity)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	return stored, nil
}

func (r *AgentOSPlanRepo) buildAndInsertPlanEvent(ctx context.Context, queries *sqlcgen.Queries, event *agentos.PlanEvent, currentSequence int64, scope planTenantScope, idempotencyKey string, transitionIdentity agentosplan.PlanTransitionSnapshotIdentity) (agentos.PlanEvent, error) {
	event.Sequence = currentSequence + 1
	if err := queries.AdvancePlanEventSequence(ctx, sqlcgen.AdvancePlanEventSequenceParams{
		PlanID:        event.PlanID,
		EventSequence: event.Sequence,
	}); err != nil {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - update sequence: %w", err)
	}

	event.EventID = fmt.Sprintf("%s:%d", event.PlanID, event.Sequence)
	if event.Timestamp.IsZero() {
		event.Timestamp = time.Now().UTC()
	}

	event.Timestamp = agentosplan.NormalizeDurableTimestamp(event.Timestamp)
	if event.Payload == nil {
		event.Payload = map[string]any{}
	}

	payloadJSON, err := marshalProcessPlatformJSON("AgentOSPlanRepo - AppendPlanEvent payload", event.Payload)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	eventJSON, err := agentos.MarshalPlanEvent(event)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	var transitionSnapshotJSON []byte
	if transitionIdentity.Digest != "" {
		transitionSnapshotJSON = transitionIdentity.JSON
	}

	storedJSON, err := queries.InsertPlanEvent(ctx, sqlcgen.InsertPlanEventParams{
		EventID:                  event.EventID,
		PlanID:                   event.PlanID,
		AccountID:                scope.AccountID,
		ProjectID:                scope.ProjectID,
		NodeID:                   event.NodeID,
		RunID:                    event.RunID,
		EventType:                string(event.EventType),
		Sequence:                 event.Sequence,
		IdempotencyKey:           idempotencyKey,
		TransitionSnapshotDigest: transitionIdentity.Digest,
		TransitionSnapshotJson:   transitionSnapshotJSON,
		PayloadJson:              payloadJSON,
		EventJson:                eventJSON,
		Timestamp:                event.Timestamp,
	})
	if err != nil {
		return r.resolvePlanEventInsertConflict(ctx, queries, scope, event.PlanID, idempotencyKey, event, transitionIdentity, err)
	}

	return agentos.UnmarshalPlanEvent(storedJSON)
}

func (r *AgentOSPlanRepo) validatePlanEventIdempotency(existing *agentos.PlanEvent, existingDigest string, requested *agentos.PlanEvent, transitionIdentity agentosplan.PlanTransitionSnapshotIdentity) error {
	if err := agentosplan.ValidatePlanEventIdempotency(existing, requested); err != nil {
		return err
	}

	if transitionIdentity.Digest != "" {
		if err := agentosplan.ValidatePlanTransitionIdempotency(existingDigest, transitionIdentity); err != nil {
			return err
		}
	}

	return nil
}

func (r *AgentOSPlanRepo) resolvePlanEventInsertConflict(ctx context.Context, queries *sqlcgen.Queries, scope planTenantScope, planID, idempotencyKey string, requestedEvent *agentos.PlanEvent, transitionIdentity agentosplan.PlanTransitionSnapshotIdentity, err error) (agentos.PlanEvent, error) {
	if !isPostgresUniqueViolation(err) {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - insert: %w", err)
	}

	existing, exists, lookupErr := r.planEventByIdempotencyKeyWith(ctx, queries, scope, planID, idempotencyKey)
	if lookupErr != nil {
		return agentos.PlanEvent{}, lookupErr
	}

	if !exists {
		return agentos.PlanEvent{}, fmt.Errorf("AgentOSPlanRepo - AppendPlanEvent - insert: %w", err)
	}

	if err := r.validatePlanEventIdempotency(&existing.Event, existing.TransitionSnapshotDigest, requestedEvent, transitionIdentity); err != nil {
		return agentos.PlanEvent{}, err
	}

	return existing.Event, nil
}

type planEventIdempotencyRecord struct {
	Event                    agentos.PlanEvent
	TransitionSnapshotDigest string
}

func (r *AgentOSPlanRepo) planEventByIdempotencyKeyWith(ctx context.Context, queries *sqlcgen.Queries, scope planTenantScope, planID, idempotencyKey string) (planEventIdempotencyRecord, bool, error) {
	row, err := queries.GetPlanEventByIdempotencyKey(ctx, sqlcgen.GetPlanEventByIdempotencyKeyParams{
		AccountID:      scope.AccountID,
		ProjectID:      scope.ProjectID,
		PlanID:         planID,
		IdempotencyKey: idempotencyKey,
	})
	if missingRow(err) {
		return planEventIdempotencyRecord{}, false, nil
	}

	if err != nil {
		return planEventIdempotencyRecord{}, false, fmt.Errorf("AgentOSPlanRepo - planEventByIdempotencyKey - query: %w", err)
	}

	event, err := agentos.UnmarshalPlanEvent(row.EventJson)
	if err != nil {
		return planEventIdempotencyRecord{}, false, err
	}

	return planEventIdempotencyRecord{
		Event:                    event,
		TransitionSnapshotDigest: row.TransitionSnapshotDigest,
	}, true, nil
}

// ListPlanEvents returns plan events matching the given stream scope, ordered by sequence.
func (r *AgentOSPlanRepo) ListPlanEvents(ctx context.Context, scope *agentos.PlanStreamScope, limit int) ([]agentos.PlanEvent, error) {
	if err := r.authorizePlanStreamScope(ctx, scope); err != nil {
		return nil, err
	}

	rows, err := r.queries.ListPlanEvents(ctx, sqlcgen.ListPlanEventsParams{
		PlanID:    scope.PlanID,
		AccountID: scope.AccountID,
		ProjectID: scope.ProjectID,
		Sequence:  scope.AfterSequence,
		NodeID:    scope.NodeID,
		RunID:     scope.RunID,
		RowLimit:  optionalInt8(limit),
	})

	return listRecords("AgentOSPlanRepo - ListPlanEvents", rows, err, func(row *[]byte) (agentos.PlanEvent, error) {
		return agentos.UnmarshalPlanEvent(*row)
	})
}

func (r *AgentOSPlanRepo) authorizePlanStreamScope(ctx context.Context, scope *agentos.PlanStreamScope) error {
	if err := agentosplan.ValidatePlanStreamScope(scope); err != nil {
		return err
	}

	spec, _, exists, err := r.GetPlan(ctx, scope.PlanID)
	if err != nil {
		return err
	}

	if !exists {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, scope.PlanID)
	}

	return agentosplan.ValidatePlanTenantAccess(agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}, &spec)
}
