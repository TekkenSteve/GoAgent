package temporal

import (
	"maps"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/pkg/postgres"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosplan"
)

func clonePlanSignal(signal *agentoscore.Signal) agentoscore.Signal {
	clone := *signal
	clone.Payload = cloneAnyMap(signal.Payload)

	return clone
}

func clonePlanControlRequest(control *agentoscore.ControlRequest) agentoscore.ControlRequest {
	clone := *control
	clone.Metadata = cloneStringMap(control.Metadata)

	return clone
}

func cloneRunPlanSpec(spec *agentos.RunPlanSpec) agentos.RunPlanSpec {
	if spec == nil {
		return agentos.RunPlanSpec{}
	}

	clone := *spec
	clone.Inputs = cloneAnyMap(spec.Inputs)
	clone.Metadata = cloneStringMap(spec.Metadata)
	clone.Nodes = clonePlanNodeSpecs(spec.Nodes)
	clone.Edges = clonePlanEdgeSpecs(spec.Edges)

	return clone
}

func clonePlanNodeSpecs(nodes []agentos.PlanNodeSpec) []agentos.PlanNodeSpec {
	if nodes == nil {
		return nil
	}

	clone := make([]agentos.PlanNodeSpec, len(nodes))
	for i := range nodes {
		node := nodes[i]
		node.Run = cloneRunSpec(&node.Run)
		node.Inputs = append([]agentos.InputMapping(nil), node.Inputs...)
		node.Outputs = append([]agentos.ArtifactSpec(nil), node.Outputs...)
		node.Conditions = append([]string(nil), node.Conditions...)
		clone[i] = node
	}

	return clone
}

func clonePlanEdgeSpecs(edges []agentos.PlanEdgeSpec) []agentos.PlanEdgeSpec {
	if edges == nil {
		return nil
	}

	clone := make([]agentos.PlanEdgeSpec, len(edges))
	for i := range edges {
		edge := edges[i]
		edge.InputMapping = append([]agentos.InputMapping(nil), edge.InputMapping...)
		clone[i] = edge
	}

	return clone
}

func cloneRunSpec(spec *agentos.RunSpec) agentos.RunSpec {
	if spec == nil {
		return agentos.RunSpec{}
	}

	clone := *spec
	clone.Metadata = cloneStringMap(spec.Metadata)
	clone.Input = cloneAnyMap(spec.Input)

	return clone
}

func cloneStringMap(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}

	clone := make(map[string]string, len(input))
	maps.Copy(clone, input)

	return clone
}

func cloneAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}

	clone := make(map[string]any, len(input))
	for key, value := range input {
		clone[key] = cloneAnyValue(value)
	}

	return clone
}

func cloneAnyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneAnyMap(typed)
	case []any:
		return cloneAnySlice(typed)
	case map[string]string:
		return cloneStringMap(typed)
	case []string:
		return append([]string(nil), typed...)
	default:
		return value
	}
}

func cloneAnySlice(input []any) []any {
	if input == nil {
		return nil
	}

	clone := make([]any, len(input))
	for i := range input {
		clone[i] = cloneAnyValue(input[i])
	}

	return clone
}

func planStartAuditRecord(spec *agentos.RunPlanSpec) *agentosplan.AuditRecord {
	return &agentosplan.AuditRecord{
		PlanID:         spec.PlanID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		Action:         agentosplan.AuditActionPlanStart,
		IdempotencyKey: spec.IdempotencyKey,
		Payload: map[string]any{
			"thread_id":  spec.ThreadID,
			"account_id": spec.AccountID,
			"project_id": spec.ProjectID,
		},
	}
}

func planSignalAuditRecord(ref agentos.PlanRef, signal *agentoscore.Signal) *agentosplan.AuditRecord {
	payload := map[string]any{
		planCommandPayloadSignalType: signal.Type,
		planCommandPayloadPayload:    signal.Payload,
	}
	if !signal.SentAt.IsZero() {
		payload[planCommandPayloadSentAt] = signal.SentAt
	}

	return &agentosplan.AuditRecord{
		PlanID:         ref.PlanID,
		AccountID:      ref.AccountID,
		ProjectID:      ref.ProjectID,
		ActorID:        signal.ActorID,
		Action:         agentosplan.AuditActionPlanSignal,
		IdempotencyKey: signal.IdempotencyKey,
		Payload:        payload,
	}
}

func planCommandFromAuditRecord(record *agentosplan.AuditRecord) agentosplan.PlanCommandRecord {
	return agentosplan.PlanCommandRecord{
		PlanID:         record.PlanID,
		AccountID:      record.AccountID,
		ProjectID:      record.ProjectID,
		ActorID:        record.ActorID,
		Action:         record.Action,
		IdempotencyKey: record.IdempotencyKey,
		Payload:        record.Payload,
		Status:         agentosplan.PlanCommandPending,
	}
}

func planEventStreamScope(scope *agentos.PlanEventScope) agentos.PlanStreamScope {
	return agentos.PlanStreamScope{
		PlanID:        scope.PlanID,
		AccountID:     scope.AccountID,
		ProjectID:     scope.ProjectID,
		NodeID:        scope.NodeID,
		RunID:         scope.RunID,
		AfterSequence: scope.AfterSequence,
	}
}

func planDebugTraceStreamScope(scope *agentos.PlanDebugTraceScope) agentos.PlanStreamScope {
	return agentos.PlanStreamScope{
		PlanID:        scope.PlanID,
		AccountID:     scope.AccountID,
		ProjectID:     scope.ProjectID,
		NodeID:        scope.NodeID,
		RunID:         scope.RunID,
		AfterSequence: scope.AfterSequence,
	}
}

func validatePlanRuntimeConfig(cfg *RuntimeConfig) error {
	if cfg == nil {
		return errPlanRuntimeConfigRequired
	}

	if err := cfg.TemporalTaskQueues.Validate(); err != nil {
		return err
	}

	if cfg.PostgresURL == "" {
		return ErrPlanRuntimePostgresURLRequired
	}

	return validateArtifactStoreConfig(&cfg.ArtifactStore, &artifactStoreValidationErrors{
		backendRequired:   ErrPlanRuntimeArtifactStoreBackendRequired,
		backendUnknown:    ErrPlanRuntimeArtifactStoreBackendUnknown,
		localRootRequired: ErrPlanRuntimeArtifactStoreLocalRootRequired,
		s3BucketRequired:  ErrPlanRuntimeArtifactStoreS3BucketRequired,
		s3RegionRequired:  ErrPlanRuntimeArtifactStoreS3RegionRequired,
		s3AccessRequired:  ErrPlanRuntimeArtifactStoreS3AccessKeyRequired,
		s3SecretRequired:  ErrPlanRuntimeArtifactStoreS3SecretKeyRequired,
	})
}

func newRuntimePostgres(cfg *RuntimeConfig) (*postgres.Postgres, error) {
	if cfg.PostgresPoolMax > 0 {
		return postgres.New(cfg.PostgresURL, postgres.MaxPoolSize(cfg.PostgresPoolMax))
	}

	return postgres.New(cfg.PostgresURL)
}
