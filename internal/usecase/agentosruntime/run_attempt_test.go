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

// The dispatch protocol tests: every actual dispatch of a run is claimed in
// the attempt store before the remote call, settled by what the call
// produced, and — when the response was lost — reconciled against the
// backend's own answers instead of re-dispatched blindly.

// errDispatchTimedOut and errBackendUnreachable stand in for the ambiguous
// transport failures a real dispatch can hit: the remote call may have been
// accepted, so the router must treat them as unresolved, not as refusals.
var (
	errDispatchTimedOut   = errors.New("dispatch timed out")
	errBackendUnreachable = errors.New("backend unreachable")
)

func attemptTestSpec(runID string) *agentos.RunSpec {
	return &agentos.RunSpec{
		RunID:          runID,
		ThreadID:       "thread-1",
		AccountID:      "acct-1",
		ProjectID:      "proj-1",
		Backend:        agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
		IdempotencyKey: "idem-" + runID,
	}
}

func newAttemptTestRouter(t *testing.T, backend AgentBackend) (*Router, *MemoryRunAttemptStore) {
	t.Helper()

	registry := NewRegistry()
	if err := registry.Register(agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}, backend); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	attempts := NewMemoryRunAttemptStore()

	router, err := NewRouter(registry, newStubRunIndex(), attempts, NewMemoryRunCommandStore(), NewMemoryRunDispatchOutbox())
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, attempts
}

// ageAttemptPastLease shifts a stored attempt's dispatch time one second
// past the dispatch lease, so probe paths run as though the lease expired.
func ageAttemptPastLease(t *testing.T, store *MemoryRunAttemptStore, runID string) {
	t.Helper()

	attemptID := agentos.AttemptIDForRun(runID, 1)

	store.mu.Lock()
	defer store.mu.Unlock()

	attempt, ok := store.attempts[attemptID]
	if !ok {
		t.Fatalf("attempt %s not found to age", attemptID)
	}

	attempt.DispatchedAt = attempt.DispatchedAt.Add(-(attemptDispatchLease + time.Second))
	store.attempts[attemptID] = attempt
}

func runAttempts(t *testing.T, store *MemoryRunAttemptStore, runID string) []agentos.RunAttempt {
	t.Helper()

	attempts, err := store.ListRunAttempts(context.Background(), runID)
	if err != nil {
		t.Fatalf("list attempts: %v", err)
	}

	return attempts
}

func TestRouterStartRecordsAttemptReceipt(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, attempts := newAttemptTestRouter(t, stub)

	if _, err := router.Start(ctx, attemptTestSpec("run-receipt")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	recorded := runAttempts(t, attempts, "run-receipt")
	if len(recorded) != 1 {
		t.Fatalf("attempts = %d, want 1", len(recorded))
	}

	attempt := recorded[0]
	if attempt.AttemptID != agentos.AttemptIDForRun("run-receipt", 1) {
		t.Fatalf("attempt id = %q, want derived identity", attempt.AttemptID)
	}

	if attempt.DispatchState != agentos.AttemptStarted {
		t.Fatalf("dispatch state = %q, want started", attempt.DispatchState)
	}

	if attempt.ReceiptAt.IsZero() {
		t.Fatal("receipt time not recorded")
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1", stub.startCount)
	}
}

func TestRouterStartLostResponseStaysUnknownAndNeverRedispatches(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errDispatchTimedOut}
	router, attempts := newAttemptTestRouter(t, stub)

	_, err := router.Start(ctx, attemptTestSpec("run-lost"))
	if !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	recorded := runAttempts(t, attempts, "run-lost")
	if len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptUnknown {
		t.Fatalf("attempts = %#v, want one unknown", recorded)
	}

	// The retry hits the probe path past the lease: the backend cannot be
	// reached, so the attempt stays unknown and no second dispatch goes out.
	stub.startErr = nil
	stub.statusErr = errBackendUnreachable

	ageAttemptPastLease(t, attempts, "run-lost")

	_, err = router.Start(ctx, attemptTestSpec("run-lost"))
	if !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("retry error = %v, want ErrAttemptDispatchUnknown", err)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1 — an unresolved dispatch must not be re-sent", stub.startCount)
	}

	unknown, err := router.GetRunAttempts(ctx, agentos.RunRef{RunID: "run-lost"})
	if err != nil || len(unknown) != 1 || unknown[0].DispatchState != agentos.AttemptUnknown {
		t.Fatalf("run attempts after retry = %#v (err %v), want still unknown", unknown, err)
	}
}

func TestRouterStartProbeWithinLeaseAnswersUnknown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errDispatchTimedOut, statusErr: fmt.Errorf("%w: run elsewhere", agentoscore.ErrRunNotFound)}
	router, attempts := newAttemptTestRouter(t, stub)

	if _, err := router.Start(ctx, attemptTestSpec("run-lease")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	// Even a definitive not-found must not re-arm the attempt while the
	// original dispatch may still be in flight.
	if _, err := router.Start(ctx, attemptTestSpec("run-lease")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("in-lease retry error = %v, want ErrAttemptDispatchUnknown", err)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1 — the lease window forbids re-dispatch", stub.startCount)
	}

	if recorded := runAttempts(t, attempts, "run-lease"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptUnknown {
		t.Fatalf("attempts = %#v, want still unknown inside the lease", recorded)
	}
}

func TestRouterStartProbeLocatesLostDispatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errDispatchTimedOut}
	router, attempts := newAttemptTestRouter(t, stub)

	if _, err := router.Start(ctx, attemptTestSpec("run-located")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	// The backend actually accepted the dispatch: the probe finds the run,
	// records the receipt the lost response never delivered, and answers
	// from the backend — one dispatch, one attempt, no re-send.
	stub.startErr = nil
	stub.statusStatus = agentos.RunStatus{RunID: "run-located", LifecycleState: "running"}

	ageAttemptPastLease(t, attempts, "run-located")

	status, err := router.Start(ctx, attemptTestSpec("run-located"))
	if err != nil {
		t.Fatalf("reconciling Start: %v", err)
	}

	if status.LifecycleState != "running" {
		t.Fatalf("status lifecycle = %q, want the backend's own answer", status.LifecycleState)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1", stub.startCount)
	}

	if recorded := runAttempts(t, attempts, "run-located"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptStarted {
		t.Fatalf("attempts = %#v, want one started attempt", recorded)
	}
}

func TestRouterStartReArmsConfirmedAbsentDispatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errDispatchTimedOut}
	router, attempts := newAttemptTestRouter(t, stub)

	if _, err := router.Start(ctx, attemptTestSpec("run-rearm")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	// The lease expires and the backend's own negative arrives: nothing was
	// ever started there, so the same attempt is re-armed and dispatched.
	ageAttemptPastLease(t, attempts, "run-rearm")

	stub.startErr = nil
	stub.statusErr = fmt.Errorf("stub: %w", agentoscore.ErrRunNotFound)

	status, err := router.Start(ctx, attemptTestSpec("run-rearm"))
	if err != nil {
		t.Fatalf("re-armed Start: %v", err)
	}

	if status.LifecycleState != "created" {
		t.Fatalf("status lifecycle = %q, want the fresh dispatch's answer", status.LifecycleState)
	}

	if stub.startCount != 2 {
		t.Fatalf("start count = %d, want 2 — the confirmed-absent attempt is re-dispatched", stub.startCount)
	}

	recorded := runAttempts(t, attempts, "run-rearm")
	if len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptStarted {
		t.Fatalf("attempts = %#v, want one started attempt under the same identity", recorded)
	}
}

func TestRouterStartRefusedDispatchIsRetriable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	// A validation refusal happens before any remote call: the attempt is
	// definitively failed, and the same identity can be dispatched again.
	stub := &stubBackend{startErr: fmt.Errorf("%w: model ref missing", agentoscore.ErrInvalidRunSpec)}
	router, attempts := newAttemptTestRouter(t, stub)

	if _, err := router.Start(ctx, attemptTestSpec("run-refused")); err == nil {
		t.Fatal("refused Start unexpectedly succeeded")
	}

	if recorded := runAttempts(t, attempts, "run-refused"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptFailed {
		t.Fatalf("attempts = %#v, want one failed attempt", recorded)
	}

	stub.startErr = nil

	if _, err := router.Start(ctx, attemptTestSpec("run-refused")); err != nil {
		t.Fatalf("retried Start: %v", err)
	}

	if stub.startCount != 2 {
		t.Fatalf("start count = %d, want 2", stub.startCount)
	}

	if recorded := runAttempts(t, attempts, "run-refused"); len(recorded) != 1 || recorded[0].DispatchState != agentos.AttemptStarted {
		t.Fatalf("attempts = %#v, want the re-dispatched attempt started", recorded)
	}
}

// startedGuardedAttempt claims one attempt and settles it as started — the
// shared setup for the settlement-guard tests below.
func startedGuardedAttempt(t *testing.T, store *MemoryRunAttemptStore, runID string) *agentos.RunAttempt {
	t.Helper()

	ctx := context.Background()
	attempt := &agentos.RunAttempt{
		AttemptID: agentos.AttemptIDForRun(runID, 1),
		RunID:     runID,
		Backend:   agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative},
	}

	if claimed, _, err := store.ClaimDispatch(ctx, attempt); err != nil || !claimed {
		t.Fatalf("claim: claimed=%v err=%v", claimed, err)
	}

	if err := store.RecordReceipt(ctx, attempt.AttemptID, "task-7"); err != nil {
		t.Fatalf("record receipt: %v", err)
	}

	return attempt
}

func TestMemoryRunAttemptStoreRefusesContradictorySettlement(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryRunAttemptStore()
	attempt := startedGuardedAttempt(t, store, "run-guards")

	if err := store.RecordFailed(ctx, attempt.AttemptID); err == nil {
		t.Fatal("record failed on a started attempt: want refused")
	}

	if err := store.RecordUnknown(ctx, attempt.AttemptID); err == nil {
		t.Fatal("record unknown on a started attempt: want refused")
	}
}

func TestMemoryRunAttemptStoreStartedAttemptIsNotClaimable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := NewMemoryRunAttemptStore()
	attempt := startedGuardedAttempt(t, store, "run-guards")

	// A started attempt is not claimable: the dispatch already happened.
	claimed, existing, err := store.ClaimDispatch(ctx, attempt)
	if err != nil || claimed || existing.DispatchState != agentos.AttemptStarted {
		t.Fatalf("re-claim started: claimed=%v existing=%#v err=%v", claimed, existing, err)
	}

	if recorded, err := store.ListRunAttempts(ctx, "run-guards"); err != nil || len(recorded) != 1 || recorded[0].BackendTaskID != "task-7" {
		t.Fatalf("list = %#v err=%v, want the receipt's task id kept", recorded, err)
	}
}
