package agentosplan

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/entity"
)

// MemoryPlanStore is an explicit in-process PlanIndex, PlanTransitionStore,
// PlanStateStore, and PlanEventStore for unit tests and embedded demos.
type MemoryPlanStore struct {
	mu                  sync.RWMutex
	specs               map[string]agentos.RunPlanSpec
	statuses            map[string]agentos.RunPlanStatus
	planKeys            map[entity.TenantIdempotencyKey]string
	events              map[string][]agentos.PlanEvent
	eventKeys           map[planEventIdempotencyKey]agentos.PlanEvent
	transitionSnapshots map[planEventIdempotencyKey]string
	commands            map[PlanCommandRef]PlanCommandRecord
	auditKeys           map[AuditRef]AuditRecord
	metrics             map[planMetricCheckpointKey]PlanMetricCheckpoint
}

type planEventIdempotencyKey struct {
	PlanID         string
	IdempotencyKey string
}

type planMetricCheckpointKey struct {
	ExporterID string
	agentos.PlanRef
}

func planMetricCheckpointKeyFromRef(exporterID string, ref agentos.PlanRef) planMetricCheckpointKey {
	return planMetricCheckpointKey{
		ExporterID: exporterID,
		PlanRef:    ref,
	}
}

// NewMemoryPlanStore creates an empty in-memory plan store.
func NewMemoryPlanStore() *MemoryPlanStore {
	return &MemoryPlanStore{
		specs:               make(map[string]agentos.RunPlanSpec),
		statuses:            make(map[string]agentos.RunPlanStatus),
		planKeys:            make(map[entity.TenantIdempotencyKey]string),
		events:              make(map[string][]agentos.PlanEvent),
		eventKeys:           make(map[planEventIdempotencyKey]agentos.PlanEvent),
		transitionSnapshots: make(map[planEventIdempotencyKey]string),
		commands:            make(map[PlanCommandRef]PlanCommandRecord),
		auditKeys:           make(map[AuditRef]AuditRecord),
		metrics:             make(map[planMetricCheckpointKey]PlanMetricCheckpoint),
	}
}

func (s *MemoryPlanStore) lookupExistingPlan(key entity.TenantIdempotencyKey, spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.lookupExistingPlanLocked(key, spec)
}

func (s *MemoryPlanStore) lookupExistingPlanLocked(key entity.TenantIdempotencyKey, spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, bool, error) {
	if existingPlanID, exists := s.planKeys[key]; exists {
		existingSpec := s.specs[existingPlanID]
		existingStatus := s.statuses[existingPlanID]

		if err := ValidatePlanStartIdempotency(&existingSpec, spec); err != nil {
			return agentos.RunPlanStatus{}, false, err
		}

		return cloneRunPlanStatus(&existingStatus), true, nil
	}

	return agentos.RunPlanStatus{}, false, nil
}

func (s *MemoryPlanStore) lookupExistingPlanIDLocked(spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, bool, error) {
	existingSpec, exists := s.specs[spec.PlanID]
	if !exists {
		return agentos.RunPlanStatus{}, false, nil
	}

	if err := ValidatePlanStartIdempotency(&existingSpec, spec); err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	existingStatus := s.statuses[spec.PlanID]

	return cloneRunPlanStatus(&existingStatus), true, nil
}

// CreatePlan persists a new plan identity with its initial state snapshot,
// deduplicating on the plan idempotency key.
func (s *MemoryPlanStore) CreatePlan(_ context.Context, spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus) (agentos.RunPlanStatus, bool, error) {
	if err := validateMemoryCreatePlanInput(spec); err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	key := entity.NewTenantIdempotencyKey(spec.AccountID, spec.ProjectID, spec.IdempotencyKey)

	if status, found, err := s.lookupExistingPlan(key, spec); found || err != nil {
		return status, false, err
	}

	if status, found, err := s.lookupExistingPlanByID(spec); found || err != nil {
		return status, false, err
	}

	snapshot, err := prepareMemoryCreatePlanSnapshot(spec, status)
	if err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	return s.createPlanSnapshot(key, spec, &snapshot)
}

func prepareMemoryCreatePlanSnapshot(spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus) (PlanStateSnapshot, error) {
	if status == nil {
		return PlanStateSnapshot{}, fmt.Errorf("%w: plan status is required", agentoscore.ErrInvalidRunPlan)
	}

	snapshot := PlanStateSnapshot{Spec: cloneRunPlanSpec(spec), Status: cloneRunPlanStatus(status)}

	return normalizeMemoryPlanStateSnapshot(&snapshot)
}

func (s *MemoryPlanStore) createPlanSnapshot(key entity.TenantIdempotencyKey, spec *agentos.RunPlanSpec, snapshot *PlanStateSnapshot) (agentos.RunPlanStatus, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if status, found, err := s.lookupExistingPlanLocked(key, spec); found || err != nil {
		return cloneRunPlanStatus(&status), false, err
	}

	if status, found, err := s.lookupExistingPlanIDLocked(spec); found || err != nil {
		return status, false, err
	}

	if err := s.savePlanStateLocked(snapshot, planStateCreateOrUpdate); err != nil {
		return agentos.RunPlanStatus{}, false, err
	}

	return cloneRunPlanStatus(&snapshot.Status), true, nil
}

func (s *MemoryPlanStore) lookupExistingPlanByID(spec *agentos.RunPlanSpec) (agentos.RunPlanStatus, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.lookupExistingPlanIDLocked(spec)
}

func validateMemoryCreatePlanInput(spec *agentos.RunPlanSpec) error {
	if spec == nil {
		return fmt.Errorf("%w: run plan spec is required", agentoscore.ErrInvalidRunPlan)
	}

	if spec.PlanID == "" {
		return fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidRunPlan)
	}

	if spec.IdempotencyKey == "" {
		return fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	return nil
}

// GetPlan returns the stored spec and latest status for a plan id.
func (s *MemoryPlanStore) GetPlan(_ context.Context, planID string) (agentos.RunPlanSpec, agentos.RunPlanStatus, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	spec, ok := s.specs[planID]
	if !ok {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, nil
	}

	status := s.statuses[planID]

	return cloneRunPlanSpec(&spec), cloneRunPlanStatus(&status), true, nil
}

// GetPlanByRef returns the stored spec and latest status for a tenant-scoped plan reference.
func (s *MemoryPlanStore) GetPlanByRef(_ context.Context, ref agentos.PlanRef) (agentos.RunPlanSpec, agentos.RunPlanStatus, bool, error) {
	if err := ValidatePlanRef(ref); err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	spec, ok := s.specs[ref.PlanID]
	if !ok {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, nil
	}

	if err := ValidatePlanTenantAccess(ref, &spec); err != nil {
		return agentos.RunPlanSpec{}, agentos.RunPlanStatus{}, false, err
	}

	status := s.statuses[ref.PlanID]

	return cloneRunPlanSpec(&spec), cloneRunPlanStatus(&status), true, nil
}

// ListPlanRefs returns plan references matching the given scope, sorted by
// last update and limited to scope.Limit.
func (s *MemoryPlanStore) ListPlanRefs(_ context.Context, scope *PlanRefScope) ([]agentos.PlanRef, error) {
	if scope == nil {
		scope = &PlanRefScope{}
	}

	if scope.Limit < 0 {
		return nil, fmt.Errorf("%w: plan ref limit must be non-negative", agentoscore.ErrInvalidPlanScope)
	}

	lifecycleStates, err := planLifecycleStateSet(scope.LifecycleStates)
	if err != nil {
		return nil, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	refs := make([]agentos.PlanRef, 0, len(s.specs))
	for planID := range s.specs {
		spec := s.specs[planID]
		status := s.statuses[planID]

		if !memoryPlanRefMatchesScope(&spec, &status, scope, lifecycleStates) {
			continue
		}

		refs = append(refs, agentos.PlanRef{
			PlanID:    spec.PlanID,
			AccountID: spec.AccountID,
			ProjectID: spec.ProjectID,
		})
	}

	sortMemoryPlanRefs(refs, s.statuses)

	if scope.Limit > 0 && len(refs) > scope.Limit {
		refs = refs[:scope.Limit]
	}

	return refs, nil
}

func planLifecycleStateSet(states []string) (map[string]struct{}, error) {
	lifecycleStates := make(map[string]struct{}, len(states))
	for _, state := range states {
		if state == "" {
			return nil, fmt.Errorf("%w: lifecycle state is required", agentoscore.ErrInvalidPlanScope)
		}

		lifecycleStates[state] = struct{}{}
	}

	return lifecycleStates, nil
}

func memoryPlanRefMatchesScope(spec *agentos.RunPlanSpec, status *agentos.RunPlanStatus, scope *PlanRefScope, lifecycleStates map[string]struct{}) bool {
	if scope.AccountID != "" && spec.AccountID != scope.AccountID {
		return false
	}

	if scope.ProjectID != "" && spec.ProjectID != scope.ProjectID {
		return false
	}

	if len(lifecycleStates) > 0 {
		if _, ok := lifecycleStates[status.LifecycleState]; !ok {
			return false
		}
	}

	return scope.UpdatedAfter.IsZero() || status.UpdatedAt.After(scope.UpdatedAfter)
}

func sortMemoryPlanRefs(refs []agentos.PlanRef, statuses map[string]agentos.RunPlanStatus) {
	sort.SliceStable(refs, func(i, j int) bool {
		left := statuses[refs[i].PlanID]
		right := statuses[refs[j].PlanID]

		if !left.UpdatedAt.Equal(right.UpdatedAt) {
			return left.UpdatedAt.Before(right.UpdatedAt)
		}

		return refs[i].PlanID < refs[j].PlanID
	})
}

// SavePlanState persists the latest reducer snapshot for an existing plan.
func (s *MemoryPlanStore) SavePlanState(_ context.Context, snapshot *PlanStateSnapshot) error {
	normalized, err := normalizeMemoryPlanStateSnapshot(snapshot)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.savePlanStateLocked(&normalized, planStateUpdateOnly)
}

func normalizeMemoryPlanStateSnapshot(snapshot *PlanStateSnapshot) (PlanStateSnapshot, error) {
	if snapshot == nil {
		return PlanStateSnapshot{}, fmt.Errorf("%w: plan state snapshot is required", agentoscore.ErrInvalidRunPlan)
	}

	if err := ValidateRunPlanScope(&snapshot.Spec); err != nil {
		return PlanStateSnapshot{}, err
	}

	normalized := clonePlanStateSnapshot(snapshot)
	if snapshot.Spec.IdempotencyKey == "" {
		return PlanStateSnapshot{}, fmt.Errorf("%w: plan idempotency key is required", agentoscore.ErrInvalidRunPlan)
	}

	normalized.Spec.RequestedAt = NormalizeDurableTimestamp(normalized.Spec.RequestedAt)
	if normalized.Status.PlanID == "" {
		normalized.Status.PlanID = normalized.Spec.PlanID
	}

	if normalized.Status.UpdatedAt.IsZero() {
		normalized.Status.UpdatedAt = time.Now().UTC()
	}

	return normalized, nil
}

type planStateSaveMode uint8

const (
	planStateUpdateOnly planStateSaveMode = iota
	planStateCreateOrUpdate
)

func (s *MemoryPlanStore) savePlanStateLocked(snapshot *PlanStateSnapshot, mode planStateSaveMode) error {
	if existingSpec, ok := s.specs[snapshot.Spec.PlanID]; ok {
		if err := ValidatePlanStateIdentity(&existingSpec, &snapshot.Spec); err != nil {
			return err
		}
	} else if mode == planStateUpdateOnly {
		return fmt.Errorf("%w: %s", agentoscore.ErrPlanRouteNotFound, snapshot.Spec.PlanID)
	}

	key := entity.NewTenantIdempotencyKey(snapshot.Spec.AccountID, snapshot.Spec.ProjectID, snapshot.Spec.IdempotencyKey)
	if existingPlanID, ok := s.planKeys[key]; ok && existingPlanID != snapshot.Spec.PlanID {
		return fmt.Errorf("%w: plan idempotency key belongs to plan %q", agentoscore.ErrInvalidRunPlan, existingPlanID)
	}

	s.specs[snapshot.Spec.PlanID] = cloneRunPlanSpec(&snapshot.Spec)
	s.statuses[snapshot.Spec.PlanID] = cloneRunPlanStatus(&snapshot.Status)
	s.planKeys[key] = snapshot.Spec.PlanID

	return nil
}

// PersistPlanTransition atomically persists one reducer snapshot with its durable
// public event, replaying idempotently when the same key is retried.
func (s *MemoryPlanStore) PersistPlanTransition(_ context.Context, snapshot *PlanStateSnapshot, event *agentos.PlanEvent, idempotencyKey string) (agentos.PlanEvent, error) {
	normalizedSnapshot, err := normalizeMemoryPlanStateSnapshot(snapshot)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	if err := validateMemoryPlanTransitionInput(&normalizedSnapshot, event, idempotencyKey); err != nil {
		return agentos.PlanEvent{}, err
	}

	transitionIdentity, err := NewPlanTransitionSnapshotIdentity(&normalizedSnapshot, idempotencyKey)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	requestedEvent := NormalizePlanEventAppendRequest(event)

	s.mu.Lock()
	defer s.mu.Unlock()

	requestedEvent, err = ScopePlanEventToSpec(&requestedEvent, &normalizedSnapshot.Spec)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	key := planEventIdempotencyKey{PlanID: requestedEvent.PlanID, IdempotencyKey: idempotencyKey}
	if existing, ok := s.eventKeys[key]; ok {
		if err := validateMemoryPlanTransitionReplay(&existing, &requestedEvent, s.transitionSnapshots[key], transitionIdentity); err != nil {
			return agentos.PlanEvent{}, err
		}

		return clonePlanEvent(&existing), nil
	}

	if err := s.savePlanStateLocked(&normalizedSnapshot, planStateUpdateOnly); err != nil {
		return agentos.PlanEvent{}, err
	}

	stored, err := s.appendPlanEventLocked(&requestedEvent, idempotencyKey)
	if err != nil {
		return agentos.PlanEvent{}, err
	}

	s.transitionSnapshots[key] = transitionIdentity.Digest

	return stored, nil
}

func validateMemoryPlanTransitionInput(snapshot *PlanStateSnapshot, event *agentos.PlanEvent, idempotencyKey string) error {
	if event == nil {
		return fmt.Errorf("%w: plan event is required", agentoscore.ErrInvalidPlanEvent)
	}

	if event.PlanID == "" {
		return fmt.Errorf("%w: plan id is required", agentoscore.ErrInvalidPlanEvent)
	}

	if event.PlanID != snapshot.Spec.PlanID {
		return fmt.Errorf("%w: event plan %q does not match snapshot plan %q", agentoscore.ErrInvalidPlanEvent, event.PlanID, snapshot.Spec.PlanID)
	}

	if idempotencyKey == "" {
		return fmt.Errorf("%w: plan event idempotency key is required", agentoscore.ErrInvalidPlanEvent)
	}

	return nil
}

func validateMemoryPlanTransitionReplay(existing, requested *agentos.PlanEvent, existingDigest string, requestedIdentity PlanTransitionSnapshotIdentity) error {
	if err := ValidatePlanEventIdempotency(existing, requested); err != nil {
		return err
	}

	return ValidatePlanTransitionIdempotency(existingDigest, requestedIdentity)
}

// LoadPlanState returns the latest persisted reducer snapshot for a plan id.
func (s *MemoryPlanStore) LoadPlanState(_ context.Context, planID string) (PlanStateSnapshot, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	spec, ok := s.specs[planID]
	if !ok {
		return PlanStateSnapshot{}, false, nil
	}

	return clonePlanStateSnapshot(&PlanStateSnapshot{
		Spec:   spec,
		Status: s.statuses[planID],
	}), true, nil
}

// AppendPlanEvent appends one durable plan event, assigning its sequence and
// event id and deduplicating on the idempotency key.
