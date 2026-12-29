package agentosplan

import (
	"maps"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

func clonePlanStateSnapshot(snapshot *PlanStateSnapshot) PlanStateSnapshot {
	if snapshot == nil {
		return PlanStateSnapshot{}
	}

	return PlanStateSnapshot{
		Spec:   cloneRunPlanSpec(&snapshot.Spec),
		Status: cloneRunPlanStatus(&snapshot.Status),
	}
}

func cloneRunPlanSpec(spec *agentos.RunPlanSpec) agentos.RunPlanSpec {
	if spec == nil {
		return agentos.RunPlanSpec{}
	}

	clone := *spec
	clone.Inputs = cloneMemoryAnyMap(spec.Inputs)
	clone.Metadata = cloneMemoryStringMap(spec.Metadata)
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

func cloneRunPlanStatus(status *agentos.RunPlanStatus) agentos.RunPlanStatus {
	if status == nil {
		return agentos.RunPlanStatus{}
	}

	clone := *status
	clone.Nodes = clonePlanNodeStatuses(status.Nodes)
	clone.ActiveRunIDs = append([]string(nil), status.ActiveRunIDs...)
	clone.Artifacts = cloneArtifactRefs(status.Artifacts)
	clone.Metadata = cloneMemoryStringMap(status.Metadata)

	return clone
}

func clonePlanNodeStatuses(nodes []agentos.PlanNodeStatus) []agentos.PlanNodeStatus {
	if nodes == nil {
		return nil
	}

	clone := make([]agentos.PlanNodeStatus, len(nodes))
	for i := range nodes {
		node := nodes[i]
		node.Artifacts = cloneArtifactRefs(node.Artifacts)
		clone[i] = node
	}

	return clone
}

func cloneRunSpec(spec *agentos.RunSpec) agentos.RunSpec {
	if spec == nil {
		return agentos.RunSpec{}
	}

	clone := *spec
	clone.Metadata = cloneMemoryStringMap(spec.Metadata)
	clone.Input = cloneMemoryAnyMap(spec.Input)

	return clone
}

func clonePlanEvents(events []agentos.PlanEvent) []agentos.PlanEvent {
	if events == nil {
		return nil
	}

	clone := make([]agentos.PlanEvent, len(events))
	for i := range events {
		clone[i] = clonePlanEvent(&events[i])
	}

	return clone
}

func clonePlanEvent(event *agentos.PlanEvent) agentos.PlanEvent {
	if event == nil {
		return agentos.PlanEvent{}
	}

	clone := *event
	clone.Payload = cloneMemoryAnyMap(event.Payload)

	return clone
}

func cloneAuditRecord(record *AuditRecord) AuditRecord {
	if record == nil {
		return AuditRecord{}
	}

	clone := *record
	clone.Payload = cloneMemoryAnyMap(record.Payload)

	return clone
}

func clonePlanCommandRecord(command *PlanCommandRecord) PlanCommandRecord {
	if command == nil {
		return PlanCommandRecord{}
	}

	clone := *command
	clone.Payload = cloneMemoryAnyMap(command.Payload)

	return clone
}

func cloneArtifactRefs(artifacts []agentoscore.ArtifactRef) []agentoscore.ArtifactRef {
	if artifacts == nil {
		return nil
	}

	clone := make([]agentoscore.ArtifactRef, len(artifacts))
	for i := range artifacts {
		artifact := artifacts[i]
		artifact.Metadata = cloneMemoryStringMap(artifact.Metadata)
		clone[i] = artifact
	}

	return clone
}

func cloneMemoryStringMap(input map[string]string) map[string]string {
	if input == nil {
		return nil
	}

	clone := make(map[string]string, len(input))
	maps.Copy(clone, input)

	return clone
}

func cloneMemoryAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}

	clone := make(map[string]any, len(input))
	for key, value := range input {
		clone[key] = cloneMemoryAnyValue(value)
	}

	return clone
}

func cloneMemoryAnyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneMemoryAnyMap(typed)
	case []any:
		return cloneMemoryAnySlice(typed)
	case map[string]string:
		return cloneMemoryStringMap(typed)
	case []string:
		return append([]string(nil), typed...)
	case []map[string]any:
		clone := make([]map[string]any, len(typed))
		for i := range typed {
			clone[i] = cloneMemoryAnyMap(typed[i])
		}

		return clone
	case []map[string]string:
		clone := make([]map[string]string, len(typed))
		for i := range typed {
			clone[i] = cloneMemoryStringMap(typed[i])
		}

		return clone
	default:
		return value
	}
}

func cloneMemoryAnySlice(input []any) []any {
	if input == nil {
		return nil
	}

	clone := make([]any, len(input))
	for i := range input {
		clone[i] = cloneMemoryAnyValue(input[i])
	}

	return clone
}

var (
	_ PlanIndex                 = (*MemoryPlanStore)(nil)
	_ PlanRefStore              = (*MemoryPlanStore)(nil)
	_ PlanTransitionStore       = (*MemoryPlanStore)(nil)
	_ PlanStateStore            = (*MemoryPlanStore)(nil)
	_ PlanEventStore            = (*MemoryPlanStore)(nil)
	_ PlanMetricCheckpointStore = (*MemoryPlanStore)(nil)
	_ PlanCommandStore          = (*MemoryPlanStore)(nil)
	_ AuditStore                = (*MemoryPlanStore)(nil)
)
