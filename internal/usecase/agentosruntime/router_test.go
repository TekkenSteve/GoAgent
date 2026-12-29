package agentosruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

const Run1 = "run-1"

func TestRouterRoutesRunOperationsToRegisteredBackend(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		UserMessage:    "hello",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	status, err := router.Start(ctx, &spec)
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	if status.RunID != Run1 {
		t.Fatalf("status run id = %q", status.RunID)
	}

	assertRoutesRunOperations(ctx, t, router, stub, ref, Run1)
}

func TestRouterRequiresExplicitBackendRef(t *testing.T) {
	t.Parallel()

	router, err := NewRouter(NewRegistry(), newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = startRun(context.Background(), router, &agentos.RunSpec{RunID: runFixtureID, AccountID: "acct-1", ProjectID: "proj-1", IdempotencyKey: "run-start-1"})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRouterStartRequiresIdempotencyKey(t *testing.T) {
	t.Parallel()

	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = startRun(context.Background(), router, &agentos.RunSpec{RunID: "run-1", Backend: ref})
	if err == nil {
		t.Fatal("expected error")
	}

	if stub.startBackend != (agentos.BackendRef{}) {
		t.Fatalf("backend was started before idempotency validation: %#v", stub.startBackend)
	}
}

func TestRouterStartRequiresTenantScope(t *testing.T) {
	t.Parallel()

	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = startRun(context.Background(), router, &agentos.RunSpec{
		RunID:          "run-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	})
	if err == nil {
		t.Fatal("expected error")
	}

	if stub.startCount != 0 {
		t.Fatalf("backend start count = %d, want 0 before tenant validation", stub.startCount)
	}
}

func TestRouterStartClaimsOwnershipBeforeBackendStart(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	if _, err := startRun(ctx, router, &agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if len(index.routeLifecycle) != 2 ||
		index.routeLifecycle[0] != RunBackendLifecycleClaiming ||
		index.routeLifecycle[1] != RunBackendLifecycleCreated {
		t.Fatalf("route lifecycle = %#v, want claim before completion", index.routeLifecycle)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1", stub.startCount)
	}
}

func TestRouterStartReusesCompletedOwnership(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	boundStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &boundStatus); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	status, err := router.Start(ctx, &spec)
	if err != nil {
		t.Fatalf("Start replay: %v", err)
	}

	if status.RunID != spec.RunID {
		t.Fatalf("status run id = %q, want %q", status.RunID, spec.RunID)
	}

	if stub.startCount != 0 {
		t.Fatalf("backend start count = %d, want 0 for completed ownership replay", stub.startCount)
	}

	if stub.statusRunID != spec.RunID {
		t.Fatalf("status run id = %q, want %q", stub.statusRunID, spec.RunID)
	}
}

func TestRouterStartRejectsBackendRunIDDrift(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{startStatus: agentos.RunStatus{RunID: "backend-run", LifecycleState: "running"}}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = startRun(ctx, router, &agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	})
	if err == nil {
		t.Fatal("Start succeeded, want run id drift error")
	}
}

func TestRouterStatusNormalizesBackendRunID(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{statusStatus: agentos.RunStatus{LifecycleState: "running"}}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	boundStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &boundStatus); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	status, err := router.Status(ctx, agentos.RunRef{RunID: spec.RunID, AccountID: spec.AccountID})
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	if status.RunID != spec.RunID {
		t.Fatalf("status run id = %q, want %q", status.RunID, spec.RunID)
	}
}

func TestRouterStatusRejectsBackendRunIDDrift(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{statusStatus: agentos.RunStatus{RunID: "backend-run", LifecycleState: "running"}}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	boundStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &boundStatus); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = router.Status(ctx, agentos.RunRef{RunID: spec.RunID})
	if err == nil {
		t.Fatal("Status succeeded, want run id drift error")
	}
}

func TestRouterSelectsBackendWhenSpecOmitsBackend(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindHTTP, Name: "research-http"}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	selector, err := NewRuleBackendSelector([]BackendSelectionRule{
		{
			Backend: ref,
			Input: map[string]any{
				"task_type": "research_report",
			},
		},
	})
	if err != nil {
		t.Fatalf("new selector: %v", err)
	}

	index := newStubRunIndex()

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	router.WithBackendSelector(selector)

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		IdempotencyKey: "run-start-1",
		Input: map[string]any{
			"task_type": "research_report",
		},
	}

	status, err := startRun(ctx, router, &spec)
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	if status.RunID != Run1 {
		t.Fatalf("status run id = %q", status.RunID)
	}

	if got := index.routes["run-1"]; got != ref {
		t.Fatalf("route = %#v, want %#v", got, ref)
	}

	if stub.startBackend != ref {
		t.Fatalf("backend passed to start = %#v, want %#v", stub.startBackend, ref)
	}

	if spec.Backend != (agentos.BackendRef{}) {
		t.Fatalf("caller spec backend = %#v, want zero value", spec.Backend)
	}
}

func TestRouterSignalAndControlDoNotShareCallerOwnedData(t *testing.T) {
	t.Parallel()

	const (
		mutatedValue = "mutated"
		storedValue  = "stored"
	)

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()
	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	status := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &status); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	signal := agentoscore.Signal{Type: agentoscore.SignalUserMessage, Payload: map[string]any{"message": storedValue}}
	if err := router.Signal(ctx, agentos.RunRef{RunID: spec.RunID}, &signal); err != nil {
		t.Fatalf("Signal: %v", err)
	}

	control := agentoscore.ControlRequest{Operation: agentoscore.ControlCancel, Metadata: map[string]string{"reason": storedValue}}
	if _, err := router.Control(ctx, agentos.RunRef{RunID: spec.RunID}, &control); err != nil {
		t.Fatalf("Control: %v", err)
	}

	signal.Payload["message"] = mutatedValue
	control.Metadata["reason"] = mutatedValue

	if stub.signal.Payload["message"] != storedValue {
		t.Fatalf("backend signal payload = %#v", stub.signal.Payload)
	}

	if stub.control.Metadata["reason"] != storedValue {
		t.Fatalf("backend control metadata = %#v", stub.control.Metadata)
	}
}

// newGatedRouter builds a router over the given backend with one bound run,
// for tests that exercise the capability gate.
func newGatedRouter(t *testing.T, backend AgentBackend) (*Router, agentos.RunSpec) {
	t.Helper()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}

	registry := NewRegistry()
	if err := registry.Register(ref, backend); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()
	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-1",
	}

	status := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &status); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, spec
}

// TestRouterGatesSignalsOnDeclaredCapabilities locks the honesty contract for
// signals: a backend that did not declare the feature never sees the call —
// the router rejects it up front instead of letting a backend accept and
// silently drop it.
func TestRouterGatesSignalsOnDeclaredCapabilities(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("signal without the capability", func(t *testing.T) {
		t.Parallel()

		stub := &stubBackend{caps: &BackendCapabilities{}}
		router, spec := newGatedRouter(t, stub)

		err := signalRun(ctx, router, spec.RunID, agentoscore.SignalPlanApprove)
		if !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Signal: want ErrUnsupportedByBackend, got %v", err)
		}

		if stub.signalRunID != "" {
			t.Fatalf("backend saw a signal it does not support: %q", stub.signalRunID)
		}
	})

	t.Run("user message without its capability", func(t *testing.T) {
		t.Parallel()

		stub := &stubBackend{caps: &BackendCapabilities{SupportsSignal: true}}
		router, spec := newGatedRouter(t, stub)

		err := signalRun(ctx, router, spec.RunID, agentoscore.SignalUserMessage)
		if !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Signal user.message: want ErrUnsupportedByBackend, got %v", err)
		}

		if stub.signalRunID != "" {
			t.Fatalf("backend saw a user message it does not support: %q", stub.signalRunID)
		}
	})
}

// TestRouterGatesControlsOnDeclaredCapabilities is the control counterpart of
// the signal gate test, including the opaque backend: one that describes no
// capabilities at all supports nothing optional.
func TestRouterGatesControlsOnDeclaredCapabilities(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("control without the capability", func(t *testing.T) {
		t.Parallel()

		stub := &stubBackend{caps: &BackendCapabilities{SupportsCancel: true}}
		router, spec := newGatedRouter(t, stub)

		err := controlRun(ctx, router, spec.RunID, agentoscore.ControlPause)
		if !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Control pause: want ErrUnsupportedByBackend, got %v", err)
		}

		if stub.controlRunID != "" {
			t.Fatalf("backend saw a control it does not support: %q", stub.controlRunID)
		}
	})

	t.Run("backend that declares no capabilities", func(t *testing.T) {
		t.Parallel()

		stub := &stubBackend{}
		router, spec := newGatedRouter(t, &opaqueBackend{stub: stub})

		if err := signalRun(ctx, router, spec.RunID, agentoscore.SignalPlanApprove); !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Signal: want ErrUnsupportedByBackend, got %v", err)
		}

		if err := controlRun(ctx, router, spec.RunID, agentoscore.ControlCancel); !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Control: want ErrUnsupportedByBackend, got %v", err)
		}

		if stub.signalRunID != "" || stub.controlRunID != "" {
			t.Fatalf("opaque backend saw optional operations: signal=%q control=%q", stub.signalRunID, stub.controlRunID)
		}
	})
}

func TestRouterStartPlanNodeBindsPlanOwnership(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	status, err := startPlanNode(ctx, router, "plan-1", "node-1", &agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "node-start-1",
	})
	if err != nil {
		t.Fatalf("StartPlanNode: %v", err)
	}

	if status.RunID != Run1 {
		t.Fatalf("status run id = %q", status.RunID)
	}

	record := index.planRoutes["run-1"]
	if record.PlanID != "plan-1" || record.NodeID != "node-1" || record.Backend != ref {
		t.Fatalf("plan route = %#v", record)
	}

	if _, ok := index.routes["run-1"]; ok {
		t.Fatalf("standalone route was written for plan node")
	}
}

func TestRouterStartPlanNodeClaimsOwnershipBeforeBackendStart(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	if _, err := startPlanNode(ctx, router, "plan-1", "node-1", &agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "node-start-1",
	}); err != nil {
		t.Fatalf("StartPlanNode: %v", err)
	}

	if len(index.planRouteLifecycle) != 2 ||
		index.planRouteLifecycle[0] != RunBackendLifecycleClaiming ||
		index.planRouteLifecycle[1] != "created" {
		t.Fatalf("plan route lifecycle = %#v, want claim before completion", index.planRouteLifecycle)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1", stub.startCount)
	}
}

func TestRouterStartPlanNodeRequiresTenantScope(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	_, err = startPlanNode(ctx, router, "plan-1", "node-1", &agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		Backend:        ref,
		IdempotencyKey: "node-start-1",
	})
	if err == nil {
		t.Fatal("expected error")
	}

	if stub.startCount != 0 {
		t.Fatalf("backend start count = %d, want 0 before tenant validation", stub.startCount)
	}
}

func TestRouterStartPlanNodeReusesCompletedOwnership(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	spec := agentos.RunSpec{
		RunID:          "run-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "node-start-1",
	}

	boundStatus := agentos.RunStatus{RunID: spec.RunID, LifecycleState: "running"}
	if err := index.BindPlanNode(ctx, "plan-1", "node-1", &spec, &boundStatus); err != nil {
		t.Fatalf("BindPlanNode: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	status, err := router.StartPlanNode(ctx, "plan-1", "node-1", &spec)
	if err != nil {
		t.Fatalf("StartPlanNode replay: %v", err)
	}

	if status.RunID != spec.RunID {
		t.Fatalf("status run id = %q, want %q", status.RunID, spec.RunID)
	}

	if stub.startCount != 0 {
		t.Fatalf("backend start count = %d, want 0 for completed ownership replay", stub.startCount)
	}

	if stub.statusRunID != spec.RunID {
		t.Fatalf("status run id = %q, want %q", stub.statusRunID, spec.RunID)
	}
}

func TestRouterRoutesMixedBackendRunsByOwnership(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	refs := []agentos.BackendRef{
		{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
		{Kind: agentos.BackendKindTemporalExternal, Name: "langgraph"},
		{Kind: agentos.BackendKindHTTP, Name: "claude-code"},
		{Kind: agentos.BackendKindGRPC, Name: "grpc-agent"},
	}
	registry := NewRegistry()

	backends := make(map[agentos.BackendRef]*stubBackend, len(refs))
	for _, ref := range refs {
		backend := &stubBackend{}

		backends[ref] = backend
		if err := registry.Register(ref, backend); err != nil {
			t.Fatalf("register %s/%s: %v", ref.Kind, ref.Name, err)
		}
	}

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	for i, ref := range refs {
		assertRoutesBackendRunByOwnership(ctx, t, router, backends[ref], ref, i)
	}
}

func assertRoutesBackendRunByOwnership(
	ctx context.Context,
	t *testing.T,
	router *Router,
	backend *stubBackend,
	ref agentos.BackendRef,
	ordinal int,
) {
	t.Helper()

	runID := runIDForBackendRef(ref)

	_, err := startRun(ctx, router, &agentos.RunSpec{
		RunID:          runID,
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        ref,
		IdempotencyKey: "run-start-" + runID,
		Input: map[string]any{
			"ordinal": ordinal,
		},
	})
	if err != nil {
		t.Fatalf("start %s/%s: %v", ref.Kind, ref.Name, err)
	}

	assertRoutesRunOperations(ctx, t, router, backend, ref, runID)
}

func runIDForBackendRef(ref agentos.BackendRef) string {
	if ref.Kind == agentos.BackendKindNative {
		return "run-native"
	}

	return "run-" + string(ref.Kind)
}

func assertRoutesRunOperations(
	ctx context.Context,
	t *testing.T,
	router *Router,
	backend *stubBackend,
	ref agentos.BackendRef,
	runID string,
) {
	t.Helper()

	if _, err := router.Status(ctx, agentos.RunRef{RunID: runID}); err != nil {
		t.Fatalf("status %s: %v", runID, err)
	}

	if err := controlRun(ctx, router, runID, agentoscore.ControlCancel); err != nil {
		t.Fatalf("control %s: %v", runID, err)
	}

	if err := signalRun(ctx, router, runID, agentoscore.SignalUserMessage); err != nil {
		t.Fatalf("signal %s: %v", runID, err)
	}

	if backend.startBackend != ref || backend.statusRunID != runID || backend.controlRunID != runID || backend.signalRunID != runID {
		t.Fatalf("backend %s/%s calls = %#v, runID=%s", ref.Kind, ref.Name, backend, runID)
	}
}

func TestRuleBackendSelectorRequiresMatchingRule(t *testing.T) {
	t.Parallel()

	selector, err := NewRuleBackendSelector([]BackendSelectionRule{
		{
			Backend: agentos.BackendRef{Kind: agentos.BackendKindHTTP, Name: "research-http"},
			Input: map[string]any{
				"task_type": "research_report",
			},
		},
	})
	if err != nil {
		t.Fatalf("new selector: %v", err)
	}

	_, err = selector.Select(context.Background(), &agentos.RunSpec{
		RunID: "run-1",
		Input: map[string]any{
			"task_type": "main",
		},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestRuleBackendSelectorRejectsRuleWithoutCriteria(t *testing.T) {
	t.Parallel()

	_, err := NewRuleBackendSelector([]BackendSelectionRule{
		{
			Name:    "default",
			Backend: agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
		},
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

type stubBackend struct {
	statusRunID  string
	controlRunID string
	signalRunID  string
	signal       agentoscore.Signal
	control      agentoscore.ControlRequest
	startBackend agentos.BackendRef
	startCount   int
	startStatus  agentos.RunStatus
	statusStatus agentos.RunStatus
	// startErr, statusErr and controlErr inject failures so dispatch
	// reconciliation and command delivery have observable outcomes; nil keeps
	// the permissive baseline.
	startErr   error
	statusErr  error
	controlErr error
	// caps narrows the stub's declared capabilities; nil means the permissive
	// baseline so ordinary routing tests stay about routing.
	caps *BackendCapabilities
}

// Capabilities reports the stub's declared features. The default claims
// everything: tests exercise the gate by narrowing it.
func (b *stubBackend) Capabilities() BackendCapabilities {
	if b.caps != nil {
		return *b.caps
	}

	return BackendCapabilities{
		SupportsSignal:            true,
		SupportsSignalUserMessage: true,
		SupportsPause:             true,
		SupportsResume:            true,
		SupportsCancel:            true,
	}
}

// opaqueBackend implements AgentBackend without CapableBackend: the router
// must treat it as supporting nothing optional. It forwards to a stub so the
// failure modes stay observable.
type opaqueBackend struct {
	stub *stubBackend
}

func (o *opaqueBackend) Start(ctx context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	return o.stub.Start(ctx, spec)
}

func (o *opaqueBackend) Signal(ctx context.Context, runID string, signal *agentoscore.Signal) error {
	return o.stub.Signal(ctx, runID, signal)
}

func (o *opaqueBackend) Control(ctx context.Context, runID string, control *agentoscore.ControlRequest) error {
	return o.stub.Control(ctx, runID, control)
}

func (o *opaqueBackend) Status(ctx context.Context, runID string) (agentos.RunStatus, error) {
	return o.stub.Status(ctx, runID)
}

func (o *opaqueBackend) Subscribe(ctx context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	return o.stub.Subscribe(ctx, scope)
}

func startRun(ctx context.Context, router *Router, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	return router.Start(ctx, spec)
}

func startPlanNode(
	ctx context.Context,
	router *Router,
	planID string,
	nodeID string,
	spec *agentos.RunSpec,
) (agentos.RunStatus, error) {
	return router.StartPlanNode(ctx, planID, nodeID, spec)
}

func controlRun(ctx context.Context, router *Router, runID string, operation agentoscore.ControlOperation) error {
	control := agentoscore.ControlRequest{Operation: operation}

	_, err := router.Control(ctx, agentos.RunRef{RunID: runID}, &control)

	return err
}

func signalRun(ctx context.Context, router *Router, runID string, signalType agentoscore.SignalType) error {
	signal := agentoscore.Signal{Type: signalType}

	return router.Signal(ctx, agentos.RunRef{RunID: runID}, &signal)
}

type stubRunIndex struct {
	routes             map[string]agentos.BackendRef
	routeKeys          map[string]string
	routeRecords       map[string]agentos.RunBackendOwnership
	routeLifecycle     []string
	planRoutes         map[string]stubPlanRoute
	planRouteLifecycle []string
}

type stubPlanRoute struct {
	PlanID         string
	NodeID         string
	Backend        agentos.BackendRef
	IdempotencyKey string
	LifecycleState string
}

func newStubRunIndex() *stubRunIndex {
	return &stubRunIndex{
		routes:       make(map[string]agentos.BackendRef),
		routeKeys:    make(map[string]string),
		routeRecords: make(map[string]agentos.RunBackendOwnership),
		planRoutes:   make(map[string]stubPlanRoute),
	}
}

func (i *stubRunIndex) Bind(_ context.Context, spec *agentos.RunSpec, status *agentos.RunStatus) error {
	i.routes[spec.RunID] = spec.Backend
	i.routeKeys[spec.RunID] = spec.IdempotencyKey
	i.routeRecords[spec.RunID] = agentos.RunBackendOwnership{
		RunID:          spec.RunID,
		ThreadID:       spec.ThreadID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		Backend:        spec.Backend,
		IdempotencyKey: spec.IdempotencyKey,
		LifecycleState: status.LifecycleState,
	}
	i.routeLifecycle = append(i.routeLifecycle, status.LifecycleState)

	return nil
}

func (i *stubRunIndex) BindPlanNode(_ context.Context, planID, nodeID string, spec *agentos.RunSpec, status *agentos.RunStatus) error {
	runID := status.RunID
	if runID == "" {
		runID = spec.RunID
	}

	i.planRoutes[runID] = stubPlanRoute{
		PlanID:         planID,
		NodeID:         nodeID,
		Backend:        spec.Backend,
		IdempotencyKey: spec.IdempotencyKey,
		LifecycleState: status.LifecycleState,
	}
	i.routeRecords[runID] = agentos.RunBackendOwnership{
		RunID:          runID,
		PlanID:         planID,
		NodeID:         nodeID,
		ThreadID:       spec.ThreadID,
		AccountID:      spec.AccountID,
		ProjectID:      spec.ProjectID,
		Backend:        spec.Backend,
		IdempotencyKey: spec.IdempotencyKey,
		LifecycleState: status.LifecycleState,
	}
	i.planRouteLifecycle = append(i.planRouteLifecycle, status.LifecycleState)

	return nil
}

func (i *stubRunIndex) GetRunBackend(_ context.Context, runID string) (agentos.RunBackendOwnership, bool, error) {
	if record, ok := i.routeRecords[runID]; ok {
		return record, true, nil
	}

	if route, ok := i.routes[runID]; ok {
		lifecycle := ""
		if len(i.routeLifecycle) > 0 {
			lifecycle = i.routeLifecycle[len(i.routeLifecycle)-1]
		}

		return agentos.RunBackendOwnership{
			RunID:          runID,
			Backend:        route,
			IdempotencyKey: i.routeKeys[runID],
			LifecycleState: lifecycle,
		}, true, nil
	}

	route, ok := i.planRoutes[runID]
	if !ok {
		return agentos.RunBackendOwnership{}, false, nil
	}

	return agentos.RunBackendOwnership{
		RunID:          runID,
		PlanID:         route.PlanID,
		NodeID:         route.NodeID,
		Backend:        route.Backend,
		IdempotencyKey: route.IdempotencyKey,
		LifecycleState: route.LifecycleState,
	}, true, nil
}

func (i *stubRunIndex) Resolve(_ context.Context, runID string) (agentos.BackendRef, error) {
	if route, ok := i.planRoutes[runID]; ok {
		return route.Backend, nil
	}

	return i.routes[runID], nil
}

func (b *stubBackend) Start(_ context.Context, spec *agentos.RunSpec) (agentos.RunStatus, error) {
	b.startBackend = spec.Backend

	b.startCount++

	if b.startErr != nil {
		return agentos.RunStatus{}, b.startErr
	}

	if b.startStatus.RunID != "" || b.startStatus.LifecycleState != "" {
		return b.startStatus, nil
	}

	return agentos.RunStatus{RunID: spec.RunID, LifecycleState: "created", UpdatedAt: time.Now()}, nil
}

func (b *stubBackend) Signal(_ context.Context, runID string, signal *agentoscore.Signal) error {
	b.signalRunID = runID
	if signal != nil {
		b.signal = *signal
	}

	return nil
}

func (b *stubBackend) Control(_ context.Context, runID string, control *agentoscore.ControlRequest) error {
	b.controlRunID = runID

	if control != nil {
		b.control = *control
	}

	return b.controlErr
}

func (b *stubBackend) Status(_ context.Context, runID string) (agentos.RunStatus, error) {
	b.statusRunID = runID

	if b.statusErr != nil {
		return agentos.RunStatus{}, b.statusErr
	}

	if b.statusStatus.RunID != "" || b.statusStatus.LifecycleState != "" {
		return b.statusStatus, nil
	}

	return agentos.RunStatus{RunID: runID}, nil
}

func (b *stubBackend) Subscribe(context.Context, agentoscore.StreamScope) (agentoscore.Subscription, error) {
	return nil, nil
}

// TestRouterConfinesRunOperationsToTheOwningAccount is the boundary the
// control plane relies on: knowing a run id is not authority to reach it.
// Status, signal and control all resolve the run through the same check, so
// each is asserted separately.
func TestRouterConfinesRunOperationsToTheOwningAccount(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	router, index, ref := routerWithOwnedRun(t)

	_ = index

	foreign := agentos.RunRef{RunID: runFixtureID, AccountID: "acct-2"}

	if _, err := router.Status(ctx, foreign); !errors.Is(err, agentoscore.ErrRunRouteNotFound) {
		t.Fatalf("Status error = %v, want ErrRunRouteNotFound", err)
	}

	signal := agentoscore.Signal{Type: agentoscore.SignalUserMessage}
	if err := router.Signal(ctx, foreign, &signal); !errors.Is(err, agentoscore.ErrRunRouteNotFound) {
		t.Fatalf("Signal error = %v, want ErrRunRouteNotFound", err)
	}

	control := agentoscore.ControlRequest{Operation: agentoscore.ControlCancel}
	if _, err := router.Control(ctx, foreign, &control); !errors.Is(err, agentoscore.ErrRunRouteNotFound) {
		t.Fatalf("Control error = %v, want ErrRunRouteNotFound", err)
	}

	// The owning account still reaches the same run.
	if _, err := router.Status(ctx, agentos.RunRef{RunID: runFixtureID, AccountID: runFixtureAccount}); err != nil {
		t.Fatalf("Status for the owning account: %v", err)
	}

	if got := backendRefFor(t, index, "run-1"); got != ref {
		t.Fatalf("route = %#v, want %#v", got, ref)
	}
}

// TestRouterTreatsAnUnknownRunAndAnotherAccountsRunAlike pins that the answer
// does not disclose existence.
func TestRouterTreatsAnUnknownRunAndAnotherAccountsRunAlike(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	router, _, _ := routerWithOwnedRun(t)

	_, foreignErr := router.Status(ctx, agentos.RunRef{RunID: runFixtureID, AccountID: "acct-2"})
	_, missingErr := router.Status(ctx, agentos.RunRef{RunID: "run-does-not-exist", AccountID: "acct-2"})

	if !errors.Is(foreignErr, agentoscore.ErrRunRouteNotFound) || !errors.Is(missingErr, agentoscore.ErrRunRouteNotFound) {
		t.Fatalf("errors = %v / %v, want the same not-found answer", foreignErr, missingErr)
	}
}

// TestRouterNarrowsToTheProjectWhenTheCallerNamesOne covers the second half of
// the reference: a caller that knows the project can only reach that project.
func TestRouterNarrowsToTheProjectWhenTheCallerNamesOne(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	router, _, _ := routerWithOwnedRun(t)

	wrongProject := agentos.RunRef{RunID: runFixtureID, AccountID: "acct-1", ProjectID: "proj-2"}
	if _, err := router.Status(ctx, wrongProject); !errors.Is(err, agentoscore.ErrRunRouteNotFound) {
		t.Fatalf("Status error = %v, want ErrRunRouteNotFound", err)
	}

	rightProject := agentos.RunRef{RunID: runFixtureID, AccountID: runFixtureAccount, ProjectID: runFixtureProject}
	if _, err := router.Status(ctx, rightProject); err != nil {
		t.Fatalf("Status for the owning project: %v", err)
	}
}

// TestRouterAllowsInProcessCallersToOmitTheAccount documents the trusted-caller
// case: plan activities and the supervisor act on runs whose ownership they
// already resolved, and say so with an empty account rather than asserting one.
func TestRouterAllowsInProcessCallersToOmitTheAccount(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	router, _, _ := routerWithOwnedRun(t)

	if _, err := router.Status(ctx, agentos.RunRef{RunID: runFixtureID}); err != nil {
		t.Fatalf("Status without an account: %v", err)
	}
}

// TestRouterRejectsAnEmptyRunID keeps the reference itself honest: the check
// cannot be skipped by omitting what it addresses.
func TestRouterRejectsAnEmptyRunID(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	router, _, _ := routerWithOwnedRun(t)

	if _, err := router.Status(ctx, agentos.RunRef{AccountID: "acct-1"}); err == nil {
		t.Fatal("Status accepted a reference with no run id")
	}
}

// runFixtureAccount and runFixtureProject are the tenant the ownership-check
// tests bind runs to.
const (
	runFixtureID      = "run-1"
	runFixtureAccount = "acct-1"
	runFixtureProject = "proj-1"
)

// routerWithOwnedRun registers one backend and binds runFixtureID to it for
// the fixture tenant, so ownership tests start from a recorded run.
func routerWithOwnedRun(t *testing.T) (*Router, *stubRunIndex, agentos.BackendRef) {
	t.Helper()

	runID := runFixtureID

	ctx := context.Background()
	ref := agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}
	stub := &stubBackend{statusStatus: agentos.RunStatus{LifecycleState: "running"}}

	registry := NewRegistry()
	if err := registry.Register(ref, stub); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	index := newStubRunIndex()

	spec := agentos.RunSpec{
		RunID:          runID,
		AccountID:      runFixtureAccount,
		ProjectID:      runFixtureProject,
		Backend:        ref,
		IdempotencyKey: runID + "-start",
	}

	boundStatus := agentos.RunStatus{RunID: runID, LifecycleState: "running"}
	if err := index.Bind(ctx, &spec, &boundStatus); err != nil {
		t.Fatalf("Bind: %v", err)
	}

	router, err := NewRouter(registry, index, NewMemoryRunAttemptStore(), NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, index, ref
}

func backendRefFor(t *testing.T, index *stubRunIndex, runID string) agentos.BackendRef {
	t.Helper()

	record, found, err := index.GetRunBackend(context.Background(), runID)
	if err != nil || !found {
		t.Fatalf("GetRunBackend(%q) = found %v, err %v", runID, found, err)
	}

	return record.Backend
}
