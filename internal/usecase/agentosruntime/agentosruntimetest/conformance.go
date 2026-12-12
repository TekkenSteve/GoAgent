// Package agentosruntimetest provides conformance helpers for AgentOS runtime implementations.
package agentosruntimetest

import (
	"context"
	"errors"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosruntime"
)

var errProbeSubscriptionClosed = errors.New("subscription already closed")

const conformanceAfterSequence = 41

// NegativeTrust states what the backend's absence answers may claim — the
// dual-backend contract the dispatch reconciliation depends on. The router
// re-arms a dispatch on ErrRunNotFound, so the distinction is a protocol,
// not a preference: a backend that can prove absence (an in-process
// registry, a stable workflow id) must wrap ErrRunNotFound; one that cannot
// must not — claiming an unverified absence would make the router re-dispatch
// on a lie.
type NegativeTrust int

const (
	// NegativeConservative: absence cannot be proven, and the backend's
	// answers must not wrap ErrRunNotFound. The zero value, because
	// unclaimed trust is the safe default — a backend that forgot to declare
	// its trust is held to the answer it may always give.
	NegativeConservative NegativeTrust = iota
	// NegativeDefinitive: the backend can prove absence, and its not-found
	// answers must wrap ErrRunNotFound — the negative the probe re-arms on.
	NegativeDefinitive
)

// BackendConformanceCase describes a backend implementation under test.
type BackendConformanceCase struct {
	Name            string
	Backend         agentosruntime.AgentBackend
	Ref             agentos.BackendRef
	RunID           string
	StatusState     string
	NegativeTrust   NegativeTrust
	SubscriberProbe *SubscriberProbe
}

// RunBackendConformance verifies the shared AgentBackend contract.
func RunBackendConformance(t *testing.T, tc *BackendConformanceCase) {
	t.Helper()

	if tc.Backend == nil {
		t.Fatal("backend is required")
	}

	if tc.Ref.Kind == "" || tc.Ref.Name == "" {
		t.Fatal("backend ref is required")
	}

	if tc.RunID == "" {
		tc.RunID = "agentos-conformance-run"
	}

	if tc.StatusState == "" {
		tc.StatusState = "running"
	}

	t.Run(tc.Name+"/start-status-signal-control-subscribe", func(t *testing.T) {
		ctx := context.Background()
		spec := agentos.RunSpec{RunID: tc.RunID, ThreadID: "agentos-conformance-thread", AccountID: "agentos-conformance-account", ProjectID: "agentos-conformance-project", UserMessage: "hello", Backend: tc.Ref, Input: map[string]any{"purpose": "conformance"}}

		assertBackendStart(ctx, t, tc.Backend, &spec, tc.RunID)
		assertBackendSignal(ctx, t, tc.Backend, tc.RunID)
		assertBackendControl(ctx, t, tc.Backend, tc.RunID)
		assertBackendStatus(ctx, t, tc.Backend, tc.RunID, tc.StatusState)
		assertBackendSubscribe(ctx, t, tc)
	})

	t.Run(tc.Name+"/negative-protocol", func(t *testing.T) {
		assertBackendNegativeProtocol(t, tc.Backend, tc.RunID, tc.NegativeTrust)
	})
}

// assertBackendNegativeProtocol locks the absence answer's contract: a
// status request for a run the backend never started must error —
// fabricating a status is the one forbidden answer — and what the error may
// claim is exactly the trust the backend declared. The probe re-arms a
// dispatch on ErrRunNotFound alone, so a conservative backend claiming it is
// as much a violation as a definitive one failing to.
func assertBackendNegativeProtocol(t *testing.T, backend agentosruntime.AgentBackend, runID string, trust NegativeTrust) {
	t.Helper()

	ctx := context.Background()

	status, err := backend.Status(ctx, runID+":never-started")
	if err == nil {
		t.Fatalf("Status for a never-started run returned %#v — a status may not be fabricated", status)
	}

	switch trust {
	case NegativeDefinitive:
		if !errors.Is(err, agentoscore.ErrRunNotFound) {
			t.Fatalf("definitive backend's absence error = %v, want it wrapped in ErrRunNotFound", err)
		}
	case NegativeConservative:
		if errors.Is(err, agentoscore.ErrRunNotFound) {
			t.Fatalf("conservative backend claimed ErrRunNotFound (%v) — the probe would re-arm a dispatch on it", err)
		}
	}
}

func assertBackendStart(ctx context.Context, t *testing.T, backend agentosruntime.AgentBackend, spec *agentos.RunSpec, runID string) {
	t.Helper()

	status, err := backend.Start(ctx, spec)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	if status.RunID != runID {
		t.Fatalf("Start status run id = %q, want %q", status.RunID, runID)
	}
}

// assertBackendSignal verifies both directions of the signal contract: a
// backend that claims the feature must deliver, and one that does not must
// reject with ErrUnsupportedByBackend — accepting and dropping is the one
// forbidden answer.
func assertBackendSignal(ctx context.Context, t *testing.T, backend agentosruntime.AgentBackend, runID string) {
	t.Helper()

	signal := agentoscore.Signal{Type: agentoscore.SignalUserMessage, IdempotencyKey: "agentos-conformance-signal", Payload: map[string]any{"content": "continue"}, SentAt: time.Date(2026, 6, 16, 12, 0, 0, 0, time.UTC)}

	err := backend.Signal(ctx, runID, &signal)

	if !agentosruntime.SignalSupported(backend, &signal) {
		if !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Signal user.message without the capability: want ErrUnsupportedByBackend, got %v", err)
		}

		return
	}

	if err != nil {
		t.Fatalf("Signal user.message: %v", err)
	}
}

// assertBackendControl verifies cancel in both capability directions, the same
// way assertBackendSignal does for signals.
func assertBackendControl(ctx context.Context, t *testing.T, backend agentosruntime.AgentBackend, runID string) {
	t.Helper()

	control := agentoscore.ControlRequest{Operation: agentoscore.ControlCancel}

	err := backend.Control(ctx, runID, &control)

	if !agentosruntime.ControlSupported(backend, control.Operation) {
		if !errors.Is(err, agentoscore.ErrUnsupportedByBackend) {
			t.Fatalf("Control cancel without the capability: want ErrUnsupportedByBackend, got %v", err)
		}

		return
	}

	if err != nil {
		t.Fatalf("Control cancel: %v", err)
	}
}

func assertBackendStatus(ctx context.Context, t *testing.T, backend agentosruntime.AgentBackend, runID, statusState string) {
	t.Helper()

	current, err := backend.Status(ctx, runID)
	if err != nil {
		t.Fatalf("Status: %v", err)
	}

	if current.RunID != runID {
		t.Fatalf("Status run id = %q, want %q", current.RunID, runID)
	}

	if current.LifecycleState != statusState {
		t.Fatalf("Status lifecycle = %q, want %q", current.LifecycleState, statusState)
	}
}

func assertBackendSubscribe(ctx context.Context, t *testing.T, tc *BackendConformanceCase) {
	t.Helper()

	if tc.SubscriberProbe == nil {
		return
	}

	subscription, err := tc.Backend.Subscribe(ctx, agentoscore.StreamScope{RunID: tc.RunID, ThreadID: "agentos-conformance-thread", AfterSequence: conformanceAfterSequence})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	t.Cleanup(func() {
		if err := subscription.Close(); err != nil {
			t.Errorf("close subscription: %v", err)
		}
	})

	if got := tc.SubscriberProbe.LastScope(); got.RunID != tc.RunID || got.AfterSequence != conformanceAfterSequence {
		t.Fatalf("Subscribe scope = %#v", got)
	}
}

// SubscriberProbe records SubscribeAgentOS calls for backend conformance tests.
type SubscriberProbe struct {
	scope agentoscore.StreamScope
}

// LifecycleProbe records LifecyclePublisher calls for backend wiring tests —
// the write-side twin of SubscriberProbe. It captures what a backend forwards
// to its data-plane lifecycle adapter (Start → PublishStarted, Status →
// PublishStatus), so a test can verify the wiring without a real bus.
type LifecycleProbe struct {
	startedSpec   agentos.RunSpec
	startedStatus agentos.RunStatus
	statuses      []agentos.RunStatus
}

// PublishStarted implements LifecyclePublisher.
func (p *LifecycleProbe) PublishStarted(_ context.Context, spec *agentos.RunSpec, status *agentos.RunStatus) error {
	if spec != nil {
		p.startedSpec = *spec
	}

	if status != nil {
		p.startedStatus = *status
	}

	return nil
}

// PublishStatus implements LifecyclePublisher.
func (p *LifecycleProbe) PublishStatus(_ context.Context, _ string, status *agentos.RunStatus) error {
	if status != nil {
		p.statuses = append(p.statuses, *status)
	}

	return nil
}

// LastStartedSpec returns the run spec of the last PublishStarted call.
func (p *LifecycleProbe) LastStartedSpec() agentos.RunSpec {
	return p.startedSpec
}

// LastStartedStatus returns the status of the last PublishStarted call.
func (p *LifecycleProbe) LastStartedStatus() agentos.RunStatus {
	return p.startedStatus
}

// Statuses returns every status forwarded by PublishStatus calls, in order.
func (p *LifecycleProbe) Statuses() []agentos.RunStatus {
	return p.statuses
}

// SubscribeAgentOS implements EventSubscriber.
func (s *SubscriberProbe) SubscribeAgentOS(_ context.Context, scope agentoscore.StreamScope) (agentoscore.Subscription, error) {
	s.scope = scope

	return &probeSubscription{events: make(chan agentoscore.Event)}, nil
}

// LastScope returns the last stream scope received by the probe.
func (s *SubscriberProbe) LastScope() agentoscore.StreamScope {
	return s.scope
}

type probeSubscription struct {
	events chan agentoscore.Event
	closed bool
}

func (s *probeSubscription) Events() <-chan agentoscore.Event {
	return s.events
}

func (s *probeSubscription) Close() error {
	if s.closed {
		return errProbeSubscriptionClosed
	}

	s.closed = true
	close(s.events)

	return nil
}
