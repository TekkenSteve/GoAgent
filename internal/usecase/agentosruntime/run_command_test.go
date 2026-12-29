package agentosruntime

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// The command protocol tests: a control intent is recorded before anything
// is handed over, its phases are recorded only as they are proven, a keyed
// re-submission converges on its command instead of re-signaling, and the
// effect is settled only by what the backend's state shows.

func commandTestSpec(runID string) *agentos.RunSpec {
	return &agentos.RunSpec{
		RunID:          runID,
		ThreadID:       "thread-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
		IdempotencyKey: "idem-" + runID,
	}
}

func newCommandTestRouter(t *testing.T, backend AgentBackend) (*Router, *MemoryRunCommandStore) {
	t.Helper()

	registry := NewRegistry()
	if err := registry.Register(agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}, backend); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	commands := NewMemoryRunCommandStore()

	router, err := NewRouter(registry, newStubRunIndex(), NewMemoryRunAttemptStore(), commands, NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, commands
}

func runCommands(t *testing.T, store *MemoryRunCommandStore, runID string) []agentos.RunCommand {
	t.Helper()

	commands, err := store.ListRunCommands(context.Background(), runID)
	if err != nil {
		t.Fatalf("list commands: %v", err)
	}

	return commands
}

func cancelRequest(key string) *agentoscore.ControlRequest {
	return &agentoscore.ControlRequest{
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: key,
		ActorID:        "actor-1",
		RequestedAt:    time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC),
	}
}

func TestRouterControlRecordsAndDeliversCommand(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-1")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	command, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-1"}, cancelRequest("cancel-1"))
	if err != nil {
		t.Fatalf("Control: %v", err)
	}

	if command.State != agentos.CommandDelivered {
		t.Fatalf("command state = %q, want delivered", command.State)
	}

	if command.CommandID != agentos.CommandIDForRun("run-cmd-1", "cancel-1") {
		t.Fatalf("command id = %q, want derived identity", command.CommandID)
	}

	if command.DeliveredAt.IsZero() {
		t.Fatal("delivery time not recorded")
	}

	if stub.controlRunID != "run-cmd-1" {
		t.Fatalf("control addressed run %q, want run-cmd-1", stub.controlRunID)
	}

	if recorded := runCommands(t, commands, "run-cmd-1"); len(recorded) != 1 || recorded[0].State != agentos.CommandDelivered {
		t.Fatalf("commands = %#v, want the delivery recorded", recorded)
	}
}

func TestRouterControlKeyedResubmitDoesNotResignal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-2")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-2"}, cancelRequest("cancel-2")); err != nil {
		t.Fatalf("first Control: %v", err)
	}

	// The re-submitted keyed intent returns its command; the backend is not
	// signaled a second time.
	again, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-2"}, cancelRequest("cancel-2"))
	if err != nil {
		t.Fatalf("re-submitted Control: %v", err)
	}

	if again.CommandID != agentos.CommandIDForRun("run-cmd-2", "cancel-2") {
		t.Fatalf("re-submitted command id = %q, want the same identity", again.CommandID)
	}

	if recorded := runCommands(t, commands, "run-cmd-2"); len(recorded) != 1 {
		t.Fatalf("commands = %d, want 1", len(recorded))
	}
}

func TestRouterControlRecordsUnsupportedRefusal(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	// The stub declares nothing optional: control is unsupported.
	stub := &stubBackend{caps: &BackendCapabilities{}}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-3")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-3"}, cancelRequest("cancel-3"))
	if err == nil {
		t.Fatal("unsupported control unexpectedly succeeded")
	}

	recorded := runCommands(t, commands, "run-cmd-3")
	if len(recorded) != 1 {
		t.Fatalf("commands = %d, want the refusal recorded", len(recorded))
	}

	if recorded[0].State != agentos.CommandUnsupported {
		t.Fatalf("refused command state = %q, want unsupported", recorded[0].State)
	}

	if recorded[0].Reason == "" {
		t.Fatal("refused command reason is empty")
	}

	if recorded[0].SettledAt.IsZero() {
		t.Fatal("refused command settle time not recorded")
	}
}

func TestRouterControlRecordsFailedHandoff(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{controlErr: errBackendUnreachable}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-4")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-4"}, cancelRequest("cancel-4")); err == nil {
		t.Fatal("failed handoff unexpectedly succeeded")
	}

	recorded := runCommands(t, commands, "run-cmd-4")
	if len(recorded) != 1 || recorded[0].State != agentos.CommandFailed {
		t.Fatalf("commands = %#v, want the failure recorded", recorded)
	}

	if recorded[0].Reason == "" {
		t.Fatal("failed command reason is empty")
	}
}

func TestRouterControlDeliversAcceptedCommandAfterCrash(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-5")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// A command accepted but never delivered — the crash window between
	// acceptance and handoff.
	created, _, err := commands.Accept(ctx, &agentos.RunCommand{
		CommandID:      agentos.CommandIDForRun("run-cmd-5", "cancel-5"),
		RunID:          "run-cmd-5",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: "cancel-5",
	})
	if err != nil || !created {
		t.Fatalf("seed accepted command: created=%v err=%v", created, err)
	}

	command, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-5"}, cancelRequest("cancel-5"))
	if err != nil {
		t.Fatalf("Control after crash: %v", err)
	}

	if command.State != agentos.CommandDelivered {
		t.Fatalf("command state = %q, want delivered on recovery", command.State)
	}

	if stub.controlRunID != "run-cmd-5" {
		t.Fatalf("control addressed run %q, want run-cmd-5", stub.controlRunID)
	}
}

func TestRouterStatusSettlesObservableEffects(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-6")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-6"}, cancelRequest("cancel-6")); err != nil {
		t.Fatalf("Control: %v", err)
	}

	// The backend's state is the only thing that can settle the effect: the
	// delivered cancel becomes effect_observed when the run reads canceled.
	stub.statusStatus = agentos.RunStatus{RunID: "run-cmd-6", LifecycleState: lifecycleCanceled}

	if _, err := router.Status(ctx, agentos.RunRef{RunID: "run-cmd-6"}); err != nil {
		t.Fatalf("Status: %v", err)
	}

	recorded := runCommands(t, commands, "run-cmd-6")
	if len(recorded) != 1 || recorded[0].State != agentos.CommandEffectObserved {
		t.Fatalf("commands = %#v, want the observed effect recorded", recorded)
	}

	if recorded[0].SettledAt.IsZero() {
		t.Fatal("observed effect settle time not recorded")
	}
}

func TestRouterStatusLeavesUnprovenEffectsDelivered(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, commands := newCommandTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-cmd-7")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	if _, err := router.Control(ctx, agentos.RunRef{RunID: "run-cmd-7"}, cancelRequest("cancel-7")); err != nil {
		t.Fatalf("Control: %v", err)
	}

	// The run still reads running: a delivered cancel is a request taken,
	// not an effect — the command stays delivered, honestly.
	stub.statusStatus = agentos.RunStatus{RunID: "run-cmd-7", LifecycleState: "running"}

	if _, err := router.Status(ctx, agentos.RunRef{RunID: "run-cmd-7"}); err != nil {
		t.Fatalf("Status: %v", err)
	}

	if recorded := runCommands(t, commands, "run-cmd-7"); len(recorded) != 1 || recorded[0].State != agentos.CommandDelivered {
		t.Fatalf("commands = %#v, want still delivered", recorded)
	}
}

// acceptedCommandStore is a store with one accepted command, ready for
// transition-guard assertions.
func acceptedCommandStore(t *testing.T) (store *MemoryRunCommandStore, commandID string) {
	t.Helper()

	store = NewMemoryRunCommandStore()
	command := &agentos.RunCommand{
		CommandID: agentos.CommandIDForRun("run-cmd-guards", "k"),
		RunID:     "run-cmd-guards",
		Operation: agentoscore.ControlCancel,
	}

	if created, _, err := store.Accept(context.Background(), command); err != nil || !created {
		t.Fatalf("accept: created=%v err=%v", created, err)
	}

	// A keyed re-accept converges on the recorded command.
	if created, existing, err := store.Accept(context.Background(), command); err != nil || created || existing.State != agentos.CommandAccepted {
		t.Fatalf("re-accept: created=%v existing=%#v err=%v", created, existing, err)
	}

	return store, command.CommandID
}

func TestMemoryRunCommandStoreDeliveryGuards(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, commandID := acceptedCommandStore(t)

	// Effect observation waits for delivery.
	if err := store.MarkEffectObserved(ctx, commandID); err == nil {
		t.Fatal("effect observed on accepted command: want refused")
	}

	if err := store.MarkDelivered(ctx, commandID); err != nil {
		t.Fatalf("mark delivered: %v", err)
	}

	// Delivery settles nothing but itself; late refusals are refused.
	if err := store.MarkUnsupported(ctx, commandID, "late"); err == nil {
		t.Fatal("unsupported after delivery: want refused")
	}

	if err := store.MarkFailed(ctx, commandID, "late"); err == nil {
		t.Fatal("failed after delivery: want refused")
	}
}

func TestMemoryRunCommandStoreObservationGuards(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, commandID := acceptedCommandStore(t)

	if err := store.MarkDelivered(ctx, commandID); err != nil {
		t.Fatalf("mark delivered: %v", err)
	}

	if err := store.MarkEffectObserved(ctx, commandID); err != nil {
		t.Fatalf("effect observed after delivery: %v", err)
	}

	// A settled command is not rewritten.
	if err := store.MarkFailed(ctx, commandID, "late"); err == nil {
		t.Fatal("failed after observation: want refused")
	}
}

// The dispatch gate: a cancel already handed to the run's owner is a fact
// the dispatch must respect — no attempt is claimed, nothing is called, and
// a re-arm whose predecessor the backend definitively reported absent
// respects it too.

func newDispatchGateRouter(
	t *testing.T,
	backend AgentBackend,
) (*Router, *MemoryRunAttemptStore, *MemoryRunCommandStore) {
	t.Helper()

	registry := NewRegistry()
	if err := registry.Register(agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}, backend); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	attempts := NewMemoryRunAttemptStore()
	commands := NewMemoryRunCommandStore()

	router, err := NewRouter(registry, newStubRunIndex(), attempts, commands, NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, attempts, commands
}

func seedCancelCommand(t *testing.T, store *MemoryRunCommandStore, runID, state string) {
	t.Helper()

	ctx := context.Background()
	commandID := agentos.CommandIDForRun(runID, "cancel-gate")

	created, _, err := store.Accept(ctx, &agentos.RunCommand{
		CommandID:      commandID,
		RunID:          runID,
		Operation:      agentoscore.ControlCancel,
		IdempotencyKey: "cancel-gate",
	})
	if err != nil || !created {
		t.Fatalf("seed cancel accept: created=%v err=%v", created, err)
	}

	if state == agentos.CommandAccepted {
		return
	}

	if err := store.MarkDelivered(ctx, commandID); err != nil {
		t.Fatalf("seed cancel delivered: %v", err)
	}

	if state == agentos.CommandEffectObserved {
		if err := store.MarkEffectObserved(ctx, commandID); err != nil {
			t.Fatalf("seed cancel observed: %v", err)
		}
	}
}

func TestRouterStartSkipsDispatchWhenCancelDelivered(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, attempts, commands := newDispatchGateRouter(t, stub)
	seedCancelCommand(t, commands, "run-gate-1", agentos.CommandDelivered)

	status, err := router.Start(ctx, commandTestSpec("run-gate-1"))
	if err != nil {
		t.Fatalf("gated Start: %v", err)
	}

	if status.LifecycleState != "canceled" {
		t.Fatalf("status lifecycle = %q, want canceled", status.LifecycleState)
	}

	if status.Reason == "" {
		t.Fatal("gated status reason is empty")
	}

	if stub.startCount != 0 {
		t.Fatalf("start count = %d, want 0 — nothing is dispatched past a delivered cancel", stub.startCount)
	}

	// The claim the gate released is recorded as a definitive non-dispatch:
	// nothing to reconcile later, nothing that could re-arm by accident.
	if recorded := runAttempts(t, attempts, "run-gate-1"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptFailed {
		t.Fatalf("attempts = %#v, want one failed attempt", recorded)
	}

	// The gate is the observation: nothing is or will be dispatched, so the
	// delivered cancel settles to effect_observed instead of dangling.
	if recorded := runCommands(t, commands, "run-gate-1"); len(recorded) != 1 || recorded[0].State != agentos.CommandEffectObserved {
		t.Fatalf("commands = %#v, want the observed effect recorded", recorded)
	}
}

func TestRouterStartSkipsDispatchWhenCancelEffectObserved(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, attempts, commands := newDispatchGateRouter(t, stub)
	seedCancelCommand(t, commands, "run-gate-2", agentos.CommandEffectObserved)

	status, err := router.Start(ctx, commandTestSpec("run-gate-2"))
	if err != nil {
		t.Fatalf("gated Start: %v", err)
	}

	if status.LifecycleState != "canceled" {
		t.Fatalf("status lifecycle = %q, want canceled", status.LifecycleState)
	}

	if stub.startCount != 0 {
		t.Fatalf("start count = %d, want 0", stub.startCount)
	}

	if recorded := runAttempts(t, attempts, "run-gate-2"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptFailed {
		t.Fatalf("attempts = %#v, want one failed attempt", recorded)
	}
}

func TestRouterStartDispatchesWhenCancelOnlyAccepted(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, attempts, commands := newDispatchGateRouter(t, stub)
	seedCancelCommand(t, commands, "run-gate-3", agentos.CommandAccepted)

	// An accepted-but-undelivered cancel is not yet applied: dispatch
	// proceeds and the delivery path races it normally.
	status, err := router.Start(ctx, commandTestSpec("run-gate-3"))
	if err != nil {
		t.Fatalf("Start under accepted cancel: %v", err)
	}

	if status.LifecycleState == "canceled" {
		t.Fatal("dispatch answered canceled without an applied cancel")
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1", stub.startCount)
	}

	if recorded := runAttempts(t, attempts, "run-gate-3"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptStarted {
		t.Fatalf("attempts = %#v, want one started attempt", recorded)
	}
}

func TestRouterRearmRespectsDeliveredCancel(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errDispatchTimedOut}
	router, attempts, commands := newDispatchGateRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-gate-4")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	// The lease expires and the backend's own negative arrives — but a
	// cancel was handed to the run's owner while the lost dispatch
	// unraveled: the re-arm respects it and dispatches nothing.
	ageAttemptPastLease(t, attempts, "run-gate-4")

	stub.startErr = nil
	stub.statusErr = fmt.Errorf("stub: %w", agentoscore.ErrRunNotFound)

	seedCancelCommand(t, commands, "run-gate-4", agentos.CommandDelivered)

	status, err := router.Start(ctx, commandTestSpec("run-gate-4"))
	if err != nil {
		t.Fatalf("gated re-arm Start: %v", err)
	}

	if status.LifecycleState != "canceled" {
		t.Fatalf("status lifecycle = %q, want canceled", status.LifecycleState)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1 — the re-arm dispatches nothing past a delivered cancel", stub.startCount)
	}

	// The probe's own fact stands: the lost dispatch is settled failed, and
	// no second attempt was claimed behind the gate.
	if recorded := runAttempts(t, attempts, "run-gate-4"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptFailed {
		t.Fatalf("attempts = %#v, want the definitive absence kept, no re-claim", recorded)
	}

	if recorded := runCommands(t, commands, "run-gate-4"); len(recorded) != 1 || recorded[0].State != agentos.CommandEffectObserved {
		t.Fatalf("commands = %#v, want the observed effect recorded", recorded)
	}
}

// Acceptance refuses environment declarations that do not validate — version
// verification starts at the contract stage, before any dispatch and before
// any outbox row exists.
func TestRouterStartRefusesUnpinnedEnvironment(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, dispatches := newRelayTestRouter(t, stub)

	spec := commandTestSpec("run-env-1")
	spec.Environment = &agentos.EnvironmentManifest{Runtime: "node-22"}

	if _, err := router.Start(ctx, spec); err == nil {
		t.Fatal("unpinned environment accepted at Start")
	}

	if stub.startCount != 0 {
		t.Fatalf("start count = %d, want 0", stub.startCount)
	}

	// Nothing was enqueued: an acceptance that refused never owed a dispatch.
	pending, err := dispatches.ClaimPending(ctx, 10, time.Nanosecond)
	if err != nil {
		t.Fatalf("claim pending: %v", err)
	}

	if len(pending) != 0 {
		t.Fatalf("pending = %d, want 0 — a refused acceptance owes nothing", len(pending))
	}
}

func TestRouterStartAcceptsPinnedEnvironment(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, _ := newRelayTestRouter(t, stub)

	spec := commandTestSpec("run-env-2")
	spec.Environment = &agentos.EnvironmentManifest{
		ImageDigest:        "sha256:1111111111111111111111111111111111111111111111111111111111111111",
		Runtime:            "node-22",
		PreparationVersion: "prep-7",
		PolicyRef:          "policy/env-default@4",
	}

	status, err := router.Start(ctx, spec)
	if err != nil {
		t.Fatalf("pinned environment rejected: %v", err)
	}

	if status.RunID != "run-env-2" {
		t.Fatalf("status run id = %q", status.RunID)
	}
}
