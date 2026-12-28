package v1

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

type agentOSPlanConsoleEndpoints struct {
	ControlEndpoint     string
	SignalEndpoint      string
	AuthorEndpoint      string
	DescriptionEndpoint string
	StatusEndpoint      string
	EventsEndpoint      string
	DebugEndpoint       string
	ArtifactsEndpoint   string
}

type agentOSPlanConsoleSignalContract struct {
	RetrySignalType  agentoscore.SignalType
	PayloadNodeIDKey string
	PayloadReasonKey string
}

type agentOSPlanConsoleView struct {
	PlanID       string
	ProjectID    string
	Status       agentOSPlanConsoleStatusView
	Nodes        []agentOSPlanConsoleNodeView
	GraphEdges   []agentOSPlanConsoleEdgeView
	ActiveRunIDs []string
	Artifacts    []agentOSPlanConsoleArtifactView
	Events       []agentOSPlanConsoleEventView
	DebugTraces  []agentOSPlanConsoleDebugTraceView
	Audits       []agentOSPlanConsoleAuditView
	agentOSPlanConsoleEndpoints
	agentOSPlanConsoleSignalContract
	Controls    []agentOSPlanConsoleControlAction
	PlanSignals []agentOSPlanConsoleSignalAction
}

type agentOSPlanConsoleStatusView struct {
	LifecycleState string
	StateClass     string
	Reason         string
	SpentTokens    string
	SpentCents     string
	UpdatedAt      string
	NodeCount      int
	ArtifactCount  int
	ActiveRunCount int
}

type agentOSPlanConsoleNodeView struct {
	NodeID         string
	RunID          string
	Backend        string
	Capability     string
	LifecycleState string
	StateClass     string
	Attempts       string
	SpentTokens    string
	SpentCents     string
	Reason         string
	ArtifactCount  int
	StartedAt      string
	CompletedAt    string
	UpdatedAt      string
	CanRetry       bool
}

type agentOSPlanConsoleEdgeView struct {
	EdgeID       string
	From         string
	To           string
	On           string
	Condition    string
	MappingCount int
}

type agentOSPlanConsoleArtifactView struct {
	ArtifactID string
	NodeID     string
	RunID      string
	Name       string
	Kind       string
	MediaType  string
	Size       string
	Digest     string
	URI        string
	CreatedAt  string
	Endpoint   string
}

type agentOSPlanConsoleEventView struct {
	Sequence  string
	EventID   string
	EventType string
	NodeID    string
	RunID     string
	Source    string
	Timestamp string
	Payload   string
}

type agentOSPlanConsoleDebugTraceView struct {
	Sequence        string
	EventType       string
	NodeID          string
	RunID           string
	Transition      string
	Capability      string
	InputResolution string
	Conditions      string
}

type agentOSPlanConsoleAuditView struct {
	AuditID        string
	Action         string
	ActorID        string
	NodeID         string
	RunID          string
	IdempotencyKey string
	CreatedAt      string
	Payload        string
}

type agentOSPlanConsoleControlAction struct {
	Label     string
	Title     string
	Operation agentoscore.ControlOperation
	Class     string
}

type agentOSPlanConsoleSignalAction struct {
	Label      string
	Title      string
	SignalType agentoscore.SignalType
	Class      string
}

func newAgentOSPlanConsoleView(ref *agentos.PlanRef, description *agentos.RunPlanDescription, events []agentos.PlanEvent, debugTraces []agentos.PlanDebugTrace, artifacts []agentoscore.ArtifactRef, audits []agentos.PlanAuditRecord) agentOSPlanConsoleView {
	scopeQuery := agentOSPlanConsoleScopeQuery(ref)
	status := description.Status

	return agentOSPlanConsoleView{
		PlanID:       ref.PlanID,
		ProjectID:    ref.ProjectID,
		Status:       newAgentOSPlanConsoleStatusView(&status),
		Nodes:        newAgentOSPlanConsoleNodeViews(description.Topology.Nodes),
		GraphEdges:   newAgentOSPlanConsoleEdgeViews(description.Topology.Edges),
		ActiveRunIDs: append([]string(nil), status.ActiveRunIDs...),
		Artifacts:    newAgentOSPlanConsoleArtifactViews(ref, artifacts),
		Events:       newAgentOSPlanConsoleEventViews(events),
		DebugTraces:  newAgentOSPlanConsoleDebugTraceViews(debugTraces),
		Audits:       newAgentOSPlanConsoleAuditViews(audits),
		agentOSPlanConsoleEndpoints: agentOSPlanConsoleEndpoints{
			ControlEndpoint:     "control",
			SignalEndpoint:      "signals",
			AuthorEndpoint:      "/v1/agentos/plans/author",
			DescriptionEndpoint: "description?" + scopeQuery,
			StatusEndpoint:      "status?" + scopeQuery,
			EventsEndpoint:      "events/history?" + scopeQuery,
			DebugEndpoint:       "debug/traces?" + scopeQuery,
			ArtifactsEndpoint:   "artifacts?" + scopeQuery,
		},
		agentOSPlanConsoleSignalContract: agentOSPlanConsoleSignalContract{
			RetrySignalType:  agentoscore.SignalPlanNodeRetry,
			PayloadNodeIDKey: agentoscore.SignalPayloadNodeID,
			PayloadReasonKey: agentoscore.SignalPayloadReason,
		},
		Controls: []agentOSPlanConsoleControlAction{
			{Label: "Pause", Title: "Pause plan", Operation: agentoscore.ControlPause, Class: NEUTRAL},
			{Label: "Resume", Title: "Resume plan", Operation: agentoscore.ControlResume, Class: "primary"},
			{Label: "Cancel", Title: "Cancel plan", Operation: agentoscore.ControlCancel, Class: "danger"},
		},
		PlanSignals: []agentOSPlanConsoleSignalAction{
			{Label: "Approve", Title: "Approve blocked plan", SignalType: agentoscore.SignalPlanApprove, Class: "primary"},
			{Label: "Reject", Title: "Reject blocked plan", SignalType: agentoscore.SignalPlanReject, Class: "danger"},
		},
	}
}

func newAgentOSPlanConsoleStatusView(status *agentos.RunPlanStatus) agentOSPlanConsoleStatusView {
	return agentOSPlanConsoleStatusView{
		LifecycleState: status.LifecycleState,
		StateClass:     agentOSPlanConsoleStateClass(status.LifecycleState),
		Reason:         status.Reason,
		SpentTokens:    strconv.FormatInt(status.BudgetUsage.SpentTokens, 10),
		SpentCents:     strconv.FormatInt(status.BudgetUsage.SpentCents, 10),
		UpdatedAt:      agentOSPlanConsoleTime(status.UpdatedAt),
		NodeCount:      len(status.Nodes),
		ArtifactCount:  len(status.Artifacts),
		ActiveRunCount: len(status.ActiveRunIDs),
	}
}

func newAgentOSPlanConsoleNodeViews(nodes []agentos.PlanTopologyNode) []agentOSPlanConsoleNodeView {
	views := make([]agentOSPlanConsoleNodeView, 0, len(nodes))
	for i := range nodes {
		node := nodes[i]
		status := node.Status
		views = append(views, agentOSPlanConsoleNodeView{
			NodeID:         node.NodeID,
			RunID:          node.RunID,
			Backend:        agentOSPlanConsoleBackend(node.Backend),
			Capability:     node.Capability,
			LifecycleState: status.LifecycleState,
			StateClass:     agentOSPlanConsoleStateClass(status.LifecycleState),
			Attempts:       strconv.FormatInt(int64(status.Attempts), 10),
			SpentTokens:    strconv.FormatInt(status.BudgetUsage.SpentTokens, 10),
			SpentCents:     strconv.FormatInt(status.BudgetUsage.SpentCents, 10),
			Reason:         status.Reason,
			ArtifactCount:  len(status.Artifacts),
			StartedAt:      agentOSPlanConsoleTime(status.StartedAt),
			CompletedAt:    agentOSPlanConsoleTime(status.CompletedAt),
			UpdatedAt:      agentOSPlanConsoleTime(status.UpdatedAt),
			CanRetry:       status.LifecycleState == agentos.PlanNodeFailed,
		})
	}

	return views
}

func newAgentOSPlanConsoleEdgeViews(edges []agentos.PlanTopologyEdge) []agentOSPlanConsoleEdgeView {
	views := make([]agentOSPlanConsoleEdgeView, 0, len(edges))
	for _, edge := range edges {
		views = append(views, agentOSPlanConsoleEdgeView{
			EdgeID:       edge.EdgeID,
			From:         edge.From,
			To:           edge.To,
			On:           string(edge.On),
			Condition:    edge.Condition,
			MappingCount: len(edge.InputMapping),
		})
	}

	return views
}

func newAgentOSPlanConsoleArtifactViews(ref *agentos.PlanRef, artifacts []agentoscore.ArtifactRef) []agentOSPlanConsoleArtifactView {
	views := make([]agentOSPlanConsoleArtifactView, 0, len(artifacts))

	scopeQuery := agentOSPlanConsoleScopeQuery(ref)

	for i := range artifacts {
		artifact := artifacts[i]
		views = append(views, agentOSPlanConsoleArtifactView{
			ArtifactID: artifact.ArtifactID,
			NodeID:     artifact.NodeID,
			RunID:      artifact.RunID,
			Name:       artifact.Name,
			Kind:       string(artifact.Kind),
			MediaType:  artifact.MediaType,
			Size:       agentOSPlanConsoleBytes(artifact.SizeBytes),
			Digest:     artifact.Digest,
			URI:        artifact.URI,
			CreatedAt:  agentOSPlanConsoleTime(artifact.CreatedAt),
			Endpoint:   "artifacts/" + url.PathEscape(artifact.ArtifactID) + "?" + scopeQuery,
		})
	}

	return views
}

func newAgentOSPlanConsoleEventViews(events []agentos.PlanEvent) []agentOSPlanConsoleEventView {
	views := make([]agentOSPlanConsoleEventView, 0, len(events))
	for i := range events {
		event := events[i]
		views = append(views, agentOSPlanConsoleEventView{
			Sequence:  strconv.FormatInt(event.Sequence, 10),
			EventID:   event.EventID,
			EventType: string(event.EventType),
			NodeID:    event.NodeID,
			RunID:     event.RunID,
			Source:    event.Source,
			Timestamp: agentOSPlanConsoleTime(event.Timestamp),
			Payload:   agentOSPlanConsoleJSON(event.Payload),
		})
	}

	return views
}

func newAgentOSPlanConsoleDebugTraceViews(traces []agentos.PlanDebugTrace) []agentOSPlanConsoleDebugTraceView {
	views := make([]agentOSPlanConsoleDebugTraceView, 0, len(traces))
	for i := range traces {
		trace := traces[i]
		views = append(views, agentOSPlanConsoleDebugTraceView{
			Sequence:        strconv.FormatInt(trace.Sequence, 10),
			EventType:       string(trace.EventType),
			NodeID:          trace.NodeID,
			RunID:           trace.RunID,
			Transition:      agentOSPlanConsoleTransition(trace.Transition),
			Capability:      agentOSPlanConsoleCapability(trace.Capability),
			InputResolution: agentOSPlanConsoleInputResolution(trace.InputResolution),
			Conditions:      agentOSPlanConsoleConditions(trace.Conditions),
		})
	}

	return views
}

func agentOSPlanConsoleTransition(transition *agentos.PlanStateTransition) string {
	if transition == nil {
		return ""
	}

	if transition.PreviousLifecycleState == "" {
		return transition.NextLifecycleState
	}

	if transition.NextLifecycleState == "" {
		return transition.PreviousLifecycleState
	}

	return transition.PreviousLifecycleState + " -> " + transition.NextLifecycleState
}

func agentOSPlanConsoleCapability(capability *agentos.PlanCapabilityTrace) string {
	if capability == nil {
		return ""
	}

	parts := []string{agentOSPlanConsoleBackend(capability.Backend), capability.Capability}
	if len(capability.Controls) > 0 {
		parts = append(parts, "controls:"+strconv.Itoa(len(capability.Controls)))
	}

	if len(capability.Signals) > 0 {
		parts = append(parts, "signals:"+strconv.Itoa(len(capability.Signals)))
	}

	if capability.HasInputSchema {
		parts = append(parts, "input-schema")
	}

	if capability.HasOutputSchema {
		parts = append(parts, "output-schema")
	}

	return strings.Join(parts, " ")
}

func agentOSPlanConsoleInputResolution(input *agentos.PlanInputResolutionTrace) string {
	if input == nil {
		return ""
	}

	parts := make([]string, 0, inputResolutionParts)
	if input.InputDigest != "" {
		parts = append(parts, "digest:"+input.InputDigest)
	}

	if len(input.InputKeys) > 0 {
		parts = append(parts, "keys:"+strings.Join(input.InputKeys, ","))
	}

	parts = append(parts, "mappings:"+strconv.Itoa(input.MappingCount))

	return strings.Join(parts, " ")
}

func agentOSPlanConsoleConditions(conditions []agentos.PlanConditionTrace) string {
	if len(conditions) == 0 {
		return ""
	}

	items := make([]string, 0, len(conditions))
	for i := range conditions {
		condition := conditions[i]
		items = append(items, condition.Expression+"="+strconv.FormatBool(condition.Result))
	}

	return strings.Join(items, "; ")
}

func newAgentOSPlanConsoleAuditViews(audits []agentos.PlanAuditRecord) []agentOSPlanConsoleAuditView {
	views := make([]agentOSPlanConsoleAuditView, 0, len(audits))
	for i := range audits {
		audit := audits[i]
		views = append(views, agentOSPlanConsoleAuditView{
			AuditID:        audit.AuditID,
			Action:         string(audit.Action),
			ActorID:        audit.ActorID,
			NodeID:         audit.NodeID,
			RunID:          audit.RunID,
			IdempotencyKey: audit.IdempotencyKey,
			CreatedAt:      agentOSPlanConsoleTime(audit.CreatedAt),
			Payload:        agentOSPlanConsoleJSON(audit.Payload),
		})
	}

	return views
}

// agentOSPlanConsoleScopeQuery builds the tenant scope the console's endpoint
// links carry. It names the project only: the account is the caller's
// credential, and a link that carried one would send a tenant the server
// ignores.
func agentOSPlanConsoleScopeQuery(ref *agentos.PlanRef) string {
	values := url.Values{}

	if ref.ProjectID != "" {
		values.Set("project_id", ref.ProjectID)
	}

	return values.Encode()
}

func agentOSPlanConsoleBackend(ref agentos.BackendRef) string {
	if ref.Name == "" {
		return string(ref.Kind)
	}

	if ref.Kind == "" {
		return ref.Name
	}

	return string(ref.Kind) + ":" + ref.Name
}

func agentOSPlanConsoleStateClass(state string) string {
	switch state {
	case agentos.PlanLifecycleSucceeded:
		return "success"
	case agentos.PlanLifecycleFailed:
		return "danger"
	case agentos.PlanLifecycleCanceled:
		return "muted"
	case agentos.PlanLifecycleBlocked:
		return "warning"
	case agentos.PlanLifecycleRunning, agentos.PlanNodeReady:
		return "active"
	case agentos.PlanLifecyclePending, agentos.PlanNodeSkipped:
		return NEUTRAL
	default:
		return NEUTRAL
	}
}

func agentOSPlanConsoleTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}

	return value.UTC().Format(time.RFC3339)
}

func agentOSPlanConsoleJSON(value any) string {
	if value == nil {
		return ""
	}

	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Sprintf("%v", value)
	}

	return string(data)
}

func agentOSPlanConsoleBytes(size int64) string {
	if size <= 0 {
		return ""
	}

	const (
		kib = 1024
		mib = kib * 1024
		gib = mib * 1024
	)
	switch {
	case size >= gib:
		return fmt.Sprintf("%.1f GiB", float64(size)/gib)
	case size >= mib:
		return fmt.Sprintf("%.1f MiB", float64(size)/mib)
	case size >= kib:
		return fmt.Sprintf("%.1f KiB", float64(size)/kib)
	default:
		return strconv.FormatInt(size, 10) + " B"
	}
}
