package agentosplan

import (
	"context"
	"fmt"
	"sort"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

func (s *MemoryPlanStore) AppendPlanEvent(_ context.Context, event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	if event == nil {
		return agentos.PlanEvent{}, fmt.Errorf("%w: plan event is required", agentoscore.ErrInvalidPlanEvent)
	}

	if event.PlanID == "" {
		return agentos.PlanEvent{}, fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if idempotencyKey == "" {
		return agentos.PlanEvent{}, fmt.Errorf("%w: plan event idempotency key is required", agentoscore.ErrInvalidPlanEvent)
	}

	requestedEvent := NormalizePlanEventAppendRequest(event)

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.appendPlanEventLocked(&requestedEvent, idempotencyKey)
}

func (s *MemoryPlanStore) appendPlanEventLocked(event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	spec, ok := s.specs[event.PlanID]
	if !ok {
		return agentos.PlanEvent{}, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, event.PlanID)
	}

	scoped, err := ScopePlanEventToSpec(event, &spec)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	key := planEventIdempotencyKey{PlanID: scoped.PlanID, IdempotencyKey: idempotencyKey}
	if existing, ok := s.eventKeys[key]; ok {
		if err := ValidatePlanEventIdempotency(&existing, &scoped); err != nil {
			return agentos.PlanEvent{}, err
		}

		return clonePlanEvent(&existing), nil
	}

	scoped.Sequence = int64(len(s.events[scoped.PlanID]) + 1)

	scoped.EventID = fmt.Sprintf("%s:%d", scoped.PlanID, scoped.Sequence)
	if scoped.Timestamp.IsZero() {
		scoped.Timestamp = time.Now().UTC()
	}

	scoped.Timestamp = NormalizeDurableTimestamp(scoped.Timestamp)
	stored := clonePlanEvent(&scoped)
	s.events[scoped.PlanID] = append(s.events[scoped.PlanID], stored)
	s.eventKeys[key] = stored

	return clonePlanEvent(&stored), nil
}

// ListPlanEvents returns the durable events of a plan matching the stream scope,
// ordered by sequence and limited to limit.
func (s *MemoryPlanStore) ListPlanEvents(_ context.Context, scope *agentos.PlanStreamScope, limit int) ([]agentos.PlanEvent, error) {
	if err := ValidatePlanStreamScope(scope); err != nil {
		return nil, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	spec, ok := s.specs[scope.PlanID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, scope.PlanID)
	}

	if err := ValidatePlanTenantAccess(agentos.PlanRef{PlanID: scope.PlanID, AccountID: scope.AccountID, ProjectID: scope.ProjectID}, &spec); err != nil {
		return nil, err
	}

	events := clonePlanEvents(s.events[scope.PlanID])
	sort.SliceStable(events, func(i, j int) bool {
		return events[i].Sequence < events[j].Sequence
	})

	return filterMemoryPlanEvents(events, scope, limit), nil
}

func filterMemoryPlanEvents(events []agentos.PlanEvent, scope *agentos.PlanStreamScope, limit int) []agentos.PlanEvent {
	filtered := make([]agentos.PlanEvent, 0, len(events))

	for i := range events {
		event := events[i]
		if !memoryPlanEventMatchesScope(&event, scope) {
			continue
		}

		filtered = append(filtered, clonePlanEvent(&event))
		if limit > 0 && len(filtered) >= limit {
			break
		}
	}

	return filtered
}

func memoryPlanEventMatchesScope(event *agentos.PlanEvent, scope *agentos.PlanStreamScope) bool {
	if event.Sequence <= scope.AfterSequence {
		return false
	}

	if scope.NodeID != "" && event.NodeID != scope.NodeID {
		return false
	}

	return scope.RunID == "" || event.RunID == scope.RunID
}

// GetPlanMetricCheckpoint returns the stored metric checkpoint for an exporter and plan reference.
func (s *MemoryPlanStore) GetPlanMetricCheckpoint(_ context.Context, exporterID string, ref agentos.PlanRef) (PlanMetricCheckpoint, bool, error) {
	if exporterID == "" {
		return PlanMetricCheckpoint{}, false, fmt.Errorf("%w: metrics exporter id is required", agentoscore.ErrInvalidRunPlan)
	}

	if err := ValidatePlanRef(ref); err != nil {
		return PlanMetricCheckpoint{}, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	checkpoint, ok := s.metrics[planMetricCheckpointKeyFromRef(exporterID, ref)]

	return checkpoint, ok, nil
}

// SavePlanMetricCheckpoint persists a metric checkpoint, rejecting backward sequence moves.
func (s *MemoryPlanStore) SavePlanMetricCheckpoint(_ context.Context, checkpoint *PlanMetricCheckpoint) error {
	if checkpoint == nil {
		return fmt.Errorf("%w: metrics checkpoint is required", agentoscore.ErrInvalidRunPlan)
	}

	ref := agentos.PlanRef{
		PlanID:    checkpoint.PlanID,
		AccountID: checkpoint.AccountID,
		ProjectID: checkpoint.ProjectID,
	}
	if err := ValidatePlanMetricCheckpointRef(checkpoint, checkpoint.ExporterID, ref); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	spec, ok := s.specs[checkpoint.PlanID]
	if !ok {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, checkpoint.PlanID)
	}

	if spec.AccountID != checkpoint.AccountID || spec.ProjectID != checkpoint.ProjectID {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, checkpoint.PlanID)
	}

	key := planMetricCheckpointKeyFromRef(checkpoint.ExporterID, ref)
	if existing, ok := s.metrics[key]; ok {
		if checkpoint.Sequence < existing.Sequence {
			return fmt.Errorf("%w: metrics checkpoint sequence moved backward from %d to %d", agentoscore.ErrInvalidRunPlan, existing.Sequence, checkpoint.Sequence)
		}
	}

	stored := *checkpoint
	if stored.UpdatedAt.IsZero() {
		stored.UpdatedAt = time.Now().UTC()
	}

	s.metrics[key] = stored

	return nil
}

// RecordAudit stores an idempotent audit record for a plan, validating the actor against plan nodes.
func (s *MemoryPlanStore) RecordAudit(_ context.Context, record *AuditRecord) (stored AuditRecord, created bool, err error) {
	if err := validateMemoryAuditRecord(record); err != nil {
		return AuditRecord{}, false, err
	}

	stored = cloneAuditRecord(record)

	s.mu.Lock()
	defer s.mu.Unlock()

	spec, ok := s.specs[stored.PlanID]
	if !ok {
		return AuditRecord{}, false, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, stored.PlanID)
	}

	stored.AccountID = spec.AccountID
	stored.ProjectID = spec.ProjectID

	ref := AuditRefFromRecord(&stored)
	if existing, ok := s.auditKeys[ref]; ok {
		if err := ValidateAuditIdempotency(&existing, &stored); err != nil {
			return AuditRecord{}, false, err
		}

		return cloneAuditRecord(&existing), false, nil
	}

	status := s.statuses[stored.PlanID]
	if err := ValidateAuditNodeRunInPlan(&stored, &spec, &status); err != nil {
		return AuditRecord{}, false, err
	}

	prepareMemoryAuditRecord(&stored, ref)

	stored = cloneAuditRecord(&stored)
	s.auditKeys[ref] = stored

	return cloneAuditRecord(&stored), true, nil
}

func validateMemoryAuditRecord(record *AuditRecord) error {
	if record == nil {
		return fmt.Errorf("%w: audit record is required", agentoscore.ErrInvalidRunPlan)
	}

	required := []struct {
		value string
		label string
	}{
		{value: record.PlanID, label: "plan id"},
		{value: string(record.Action), label: "audit action"},
		{value: record.IdempotencyKey, label: "audit idempotency key"},
	}

	for _, field := range required {
		if field.value == "" {
			return fmt.Errorf("%w: %s is required", agentoscore.ErrInvalidRunPlan, field.label)
		}
	}

	return nil
}

func prepareMemoryAuditRecord(record *AuditRecord, ref AuditRef) {
	if record.AuditID == "" {
		record.AuditID = AuditIDFromRef(ref)
	}

	if record.CreatedAt.IsZero() {
		record.CreatedAt = time.Now().UTC()
	}

	if record.Payload == nil {
		record.Payload = map[string]any{}
	}
}

// RecordPlanCommand stores an idempotent outbox command for a plan.
