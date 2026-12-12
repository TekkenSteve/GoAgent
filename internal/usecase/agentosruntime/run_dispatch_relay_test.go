package agentosruntime

import (
	"context"
	"errors"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// The dispatch outbox tests: acceptance writes the intent, the settling
// dispatch drops it, the relay re-drives what remains — and the claim lease
// keeps two relays off the same acceptance.

func newRelayTestRouter(t *testing.T, backend AgentBackend) (*Router, *MemoryRunDispatchOutbox) {
	t.Helper()

	registry := NewRegistry()
	if err := registry.Register(agentos.BackendRef{Kind: agentos.BackendKindNative, Name: agentos.BackendNameGoAgentNative}, backend); err != nil {
		t.Fatalf("register backend: %v", err)
	}

	dispatches := NewMemoryRunDispatchOutbox()

	router, err := NewRouter(
		registry,
		newStubRunIndex(),
		NewMemoryRunAttemptStore(),
		NewMemoryRunCommandStore(),
		dispatches,
	)
	if err != nil {
		t.Fatalf("new router: %v", err)
	}

	return router, dispatches
}

func pendingCount(t *testing.T, outbox *MemoryRunDispatchOutbox) int {
	t.Helper()

	pending, err := outbox.ClaimPending(context.Background(), 100, time.Nanosecond)
	if err != nil {
		t.Fatalf("count pending: %v", err)
	}

	return len(pending)
}

func TestRouterStartEnqueuesAndCompletesDispatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, dispatches := newRelayTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-relay-1")); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// A settled dispatch owes nothing: the happy path leaves no row behind.
	if got := pendingCount(t, dispatches); got != 0 {
		t.Fatalf("pending after settled Start = %d, want 0", got)
	}
}

func TestRouterStartFailureLeavesDispatchIntent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errBackendUnreachable}
	router, dispatches := newRelayTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-relay-2")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	// The acceptance still owes a dispatch: the row stands for the relay.
	if got := pendingCount(t, dispatches); got != 1 {
		t.Fatalf("pending after failed dispatch = %d, want 1", got)
	}
}

func TestDispatchRelayRedrivesOrphanedAcceptance(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{}
	router, dispatches := newRelayTestRouter(t, stub)

	// The crash window: the acceptance's row exists, nothing was dispatched.
	orphan := commandTestSpec("run-relay-3")
	if err := dispatches.Enqueue(ctx, orphan); err != nil {
		t.Fatalf("seed orphan: %v", err)
	}

	relay, err := NewRunDispatchRelay(router, dispatches)
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}

	result, err := relay.RelayOnce(ctx)
	if err != nil {
		t.Fatalf("RelayOnce: %v", err)
	}

	if result.Claimed != 1 || result.Completed != 1 || result.Deferred != 0 {
		t.Fatalf("result = %+v, want one claimed and completed", result)
	}

	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1 — the relay finishes the acceptance", stub.startCount)
	}

	if got := pendingCount(t, dispatches); got != 0 {
		t.Fatalf("pending after relay = %d, want 0", got)
	}
}

func TestDispatchRelayDefersUnresolvedRedrive(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	stub := &stubBackend{startErr: errBackendUnreachable}
	router, dispatches := newRelayTestRouter(t, stub)

	if _, err := router.Start(ctx, commandTestSpec("run-relay-4")); !errors.Is(err, agentoscore.ErrAttemptDispatchUnknown) {
		t.Fatalf("Start error = %v, want ErrAttemptDispatchUnknown", err)
	}

	relay, err := NewRunDispatchRelay(router, dispatches)
	if err != nil {
		t.Fatalf("new relay: %v", err)
	}

	result, err := relay.RelayOnce(ctx)
	if err != nil {
		t.Fatalf("RelayOnce: %v", err)
	}

	if result.Deferred != 1 || result.Completed != 0 {
		t.Fatalf("result = %+v, want one deferred", result)
	}

	// The deferral is behind the dispatch lease: an unknown attempt may not
	// be probed inside it, so the row must not be hot-retried.
	pending, err := dispatches.ClaimPending(ctx, 10, time.Nanosecond)
	if err != nil {
		t.Fatalf("claim after defer: %v", err)
	}

	if len(pending) != 0 {
		t.Fatalf("pending immediately after defer = %d, want 0 until the backoff passes", len(pending))
	}

	// The redrive hit the dispatch lease: the unknown attempt may still be
	// in flight, so the probe refuses to re-send inside it — one remote
	// start total, and the row waits out the backoff to probe again.
	if stub.startCount != 1 {
		t.Fatalf("start count = %d, want 1 — the lease refuses a hot re-send", stub.startCount)
	}
}

func TestMemoryRunDispatchOutboxClaimLease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	outbox := NewMemoryRunDispatchOutbox()
	spec := commandTestSpec("run-relay-lease")

	if err := outbox.Enqueue(ctx, spec); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	first, err := outbox.ClaimPending(ctx, 10, time.Minute)
	if err != nil || len(first) != 1 {
		t.Fatalf("first claim = %d (err %v), want 1", len(first), err)
	}

	// The lease parks the row: a second claim inside it gets nothing.
	second, err := outbox.ClaimPending(ctx, 10, time.Minute)
	if err != nil || len(second) != 0 {
		t.Fatalf("second claim inside lease = %d (err %v), want 0", len(second), err)
	}

	// Completion drops the row; the acceptance owes nothing more.
	if err := outbox.Complete(ctx, spec.RunID); err != nil {
		t.Fatalf("complete: %v", err)
	}

	after, err := outbox.ClaimPending(ctx, 10, time.Nanosecond)
	if err != nil || len(after) != 0 {
		t.Fatalf("claim after complete = %d (err %v), want 0", len(after), err)
	}
}

func TestRelayBackoffStartsAtDispatchLease(t *testing.T) {
	t.Parallel()

	if got := relayBackoff(1); got != attemptDispatchLease {
		t.Fatalf("first backoff = %v, want the dispatch lease %v", got, attemptDispatchLease)
	}

	if got := relayBackoff(100); got != relayBackoffCap {
		t.Fatalf("large backoff = %v, want the cap %v", got, relayBackoffCap)
	}

	if got := relayBackoff(3); got != 4*attemptDispatchLease {
		t.Fatalf("third backoff = %v, want %v", got, 4*attemptDispatchLease)
	}
}
