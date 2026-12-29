package agentosplan

import (
	"context"
	"fmt"
	"sort"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

func (s *MemoryPlanStore) RecordPlanCommand(_ context.Context, command *PlanCommandRecord) (PlanCommandRecord, bool, error) {
	if err := validateMemoryPlanCommandRecord(command); err != nil {
		return PlanCommandRecord{}, false, err
	}

	stored := clonePlanCommandRecord(command)

	s.mu.Lock()
	defer s.mu.Unlock()

	spec, ok := s.specs[stored.PlanID]
	if !ok {
		return PlanCommandRecord{}, false, fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, stored.PlanID)
	}

	stored.AccountID = spec.AccountID
	stored.ProjectID = spec.ProjectID

	ref := PlanCommandRefFromRecord(&stored)
	if existing, ok := s.commands[ref]; ok {
		if err := ValidatePlanCommandIdempotency(&existing, &stored); err != nil {
			return PlanCommandRecord{}, false, err
		}

		return clonePlanCommandRecord(&existing), false, nil
	}

	if err := prepareMemoryPlanCommandRecord(&stored, ref); err != nil {
		return PlanCommandRecord{}, false, err
	}

	stored = clonePlanCommandRecord(&stored)
	s.commands[ref] = stored

	return clonePlanCommandRecord(&stored), true, nil
}

func validateMemoryPlanCommandRecord(command *PlanCommandRecord) error {
	if command == nil {
		return fmt.Errorf("%w: command record is required", agentoscore.ErrInvalidRunPlan)
	}

	required := []struct {
		value string
		label string
	}{
		{value: command.PlanID, label: "plan id"},
		{value: string(command.Action), label: "command action"},
		{value: command.IdempotencyKey, label: "command idempotency key"},
	}

	for _, field := range required {
		if field.value == "" {
			return fmt.Errorf("%w: %s is required", agentoscore.ErrInvalidRunPlan, field.label)
		}
	}

	return nil
}

func prepareMemoryPlanCommandRecord(command *PlanCommandRecord, ref PlanCommandRef) error {
	if command.CommandID == "" {
		command.CommandID = PlanCommandIDFromRef(ref)
	}

	status, err := NormalizeNewPlanCommandStatus(command.Status)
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

// GetPlanCommand returns the stored command for a plan command reference.
func (s *MemoryPlanStore) GetPlanCommand(_ context.Context, ref PlanCommandRef) (PlanCommandRecord, bool, error) {
	if err := ValidatePlanCommandRef(ref); err != nil {
		return PlanCommandRecord{}, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	command, ok := s.commands[ref]

	return clonePlanCommandRecord(&command), ok, nil
}

// ListRecoverablePlanCommands returns recoverable commands matching the given scope, sorted and limited.
func (s *MemoryPlanStore) ListRecoverablePlanCommands(_ context.Context, scope *PlanCommandScope) ([]PlanCommandRecord, error) {
	statuses, err := RecoverablePlanCommandStatuses(scope)
	if err != nil {
		return nil, err
	}

	statusSet := make(map[PlanCommandStatus]struct{}, len(statuses))
	for i := range statuses {
		status := statuses[i]
		statusSet[status] = struct{}{}
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	commands := make([]PlanCommandRecord, 0, len(s.commands))
	for key := range s.commands {
		command := s.commands[key]

		if !memoryPlanCommandMatchesScope(&command, scope, statusSet) {
			continue
		}

		commands = append(commands, clonePlanCommandRecord(&command))
	}

	sortPlanCommandRecords(commands)

	if scope.Limit > 0 && len(commands) > scope.Limit {
		commands = commands[:scope.Limit]
	}

	return commands, nil
}

func memoryPlanCommandMatchesScope(command *PlanCommandRecord, scope *PlanCommandScope, statusSet map[PlanCommandStatus]struct{}) bool {
	if scope.PlanID != "" && command.PlanID != scope.PlanID {
		return false
	}

	if scope.AccountID != "" && command.AccountID != scope.AccountID {
		return false
	}

	if scope.ProjectID != "" && command.ProjectID != scope.ProjectID {
		return false
	}

	if scope.Action != "" && command.Action != scope.Action {
		return false
	}

	_, ok := statusSet[command.Status]

	return ok
}

func sortPlanCommandRecords(commands []PlanCommandRecord) {
	sort.SliceStable(commands, func(i, j int) bool {
		if !commands[i].UpdatedAt.Equal(commands[j].UpdatedAt) {
			return commands[i].UpdatedAt.Before(commands[j].UpdatedAt)
		}

		return commands[i].CommandID < commands[j].CommandID
	})
}

// MarkPlanCommandDelivered transitions a command to delivered, requiring its durable audit record.
func (s *MemoryPlanStore) MarkPlanCommandDelivered(_ context.Context, ref PlanCommandRef) (PlanCommandRecord, error) {
	return s.updatePlanCommandStatus(ref, PlanCommandDelivered, "")
}

// MarkPlanCommandFailed transitions a command to failed with the given reason.
func (s *MemoryPlanStore) MarkPlanCommandFailed(_ context.Context, ref PlanCommandRef, reason string) (PlanCommandRecord, error) {
	return s.updatePlanCommandStatus(ref, PlanCommandFailed, reason)
}

func (s *MemoryPlanStore) updatePlanCommandStatus(ref PlanCommandRef, status PlanCommandStatus, reason string) (PlanCommandRecord, error) {
	if err := ValidatePlanCommandRef(ref); err != nil {
		return PlanCommandRecord{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	command, ok := s.commands[ref]
	if !ok {
		return PlanCommandRecord{}, fmt.Errorf("%w: command %q", agentoscore.ErrInvalidRunPlan, ref.IdempotencyKey)
	}

	if err := ValidatePlanCommandStatusTransition(command.Status, status); err != nil {
		return PlanCommandRecord{}, err
	}

	if status == PlanCommandDelivered {
		commandAudit := AuditRecordFromPlanCommand(&command)
		audit, ok := s.auditKeys[AuditRefFromRecord(&commandAudit)]

		if !ok {
			return PlanCommandRecord{}, fmt.Errorf("%w: delivered command requires durable audit %q", agentoscore.ErrInvalidRunPlan, ref.IdempotencyKey)
		}

		if err := ValidatePlanCommandDeliveredAudit(&command, &audit); err != nil {
			return PlanCommandRecord{}, err
		}
	}

	command.Status = status
	command.FailureReason = reason
	command.UpdatedAt = time.Now().UTC()
	command = clonePlanCommandRecord(&command)
	s.commands[ref] = command

	return clonePlanCommandRecord(&command), nil
}

// GetAuditRecord returns the stored audit record for an audit reference.
func (s *MemoryPlanStore) GetAuditRecord(_ context.Context, ref AuditRef) (record AuditRecord, found bool, err error) {
	if err := ValidateAuditRef(ref); err != nil {
		return AuditRecord{}, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	stored, ok := s.auditKeys[ref]

	return cloneAuditRecord(&stored), ok, nil
}

// ListAuditRecords returns the audit records of a plan matching the audit scope, sorted and limited.
func (s *MemoryPlanStore) ListAuditRecords(_ context.Context, scope *agentos.PlanAuditScope) ([]agentos.PlanAuditRecord, error) {
	if err := ValidatePlanAuditScope(scope); err != nil {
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

	records := make([]AuditRecord, 0, len(s.auditKeys))
	for key := range s.auditKeys {
		record := s.auditKeys[key]

		if !memoryAuditRecordMatchesScope(&record, scope) {
			continue
		}

		records = append(records, cloneAuditRecord(&record))
	}

	sortAuditRecords(records)

	if scope.Limit > 0 && len(records) > scope.Limit {
		records = records[:scope.Limit]
	}

	audits := make([]agentos.PlanAuditRecord, 0, len(records))
	for i := range records {
		record := &records[i]
		audits = append(audits, PlanAuditRecordFromAuditRecord(record))
	}

	return audits, nil
}

func memoryAuditRecordMatchesScope(record *AuditRecord, scope *agentos.PlanAuditScope) bool {
	if record.PlanID != scope.PlanID {
		return false
	}

	if scope.NodeID != "" && record.NodeID != scope.NodeID {
		return false
	}

	if scope.RunID != "" && record.RunID != scope.RunID {
		return false
	}

	return scope.Action == "" || string(record.Action) == string(scope.Action)
}

func sortAuditRecords(records []AuditRecord) {
	sort.SliceStable(records, func(i, j int) bool {
		if records[i].CreatedAt.Equal(records[j].CreatedAt) {
			return records[i].AuditID < records[j].AuditID
		}

		return records[i].CreatedAt.Before(records[j].CreatedAt)
	})
}
