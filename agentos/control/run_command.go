package control

import (
	"strconv"
	"time"

	"github.com/TekkenSteve/GoAgent/agentos/core"
)

// Command states — the phases one control intent moves through, as the
// control plane records them. Acceptance and delivery are facts the control
// plane records about itself; the effect is a fact only the backend's
// observable state can settle, which is why it is a separate state and never
// a side effect of delivery.
const (
	// CommandAccepted marks a durable intent: the request is recorded, and
	// nothing has been handed to the run's owner yet. A retry after a crash
	// finds it here and delivers it.
	CommandAccepted = "accepted"
	// CommandDelivered marks a handoff the owning backend accepted. Delivery
	// is not the effect: a delivered cancel is a request the run's owner has
	// taken, not proof the run stopped.
	CommandDelivered = "delivered"
	// CommandEffectObserved marks a delivered command whose effect the
	// backend's observable state shows. Only observation settles it — a
	// backend without an independent confirmation stage leaves the command
	// delivered rather than faking this state.
	CommandEffectObserved = "effect_observed"
	// CommandUnsupported marks a capability refusal: the backend owning the
	// run never claimed this operation, and nothing was handed over.
	CommandUnsupported = "unsupported"
	// CommandFailed marks a handoff that failed before the backend accepted
	// it. The intent stands recorded; the failure is the outcome so far.
	CommandFailed = "failed"
)

// RunCommand is one durable control intent for a run: the "the caller wants
// this run canceled/paused/resumed" fact, recorded before anything is
// handed to the run's owner, and tracked through what provably happened to
// it. Submitting a control operation returns this record — the operation the
// caller can ask about afterwards — and re-submitting with the same
// idempotency key returns the same record instead of issuing a second
// command.
type RunCommand struct {
	CommandID string `json:"command_id"`
	RunID     string `json:"run_id"`
	// AccountID and ProjectID are the command's tenant scope — the same pair
	// the run carries, recorded with the intent so the record is readable
	// and isolated on its own.
	AccountID string `json:"account_id,omitempty"`
	ProjectID string `json:"project_id,omitempty"`
	// Operation is the control intent: cancel, pause, or resume.
	Operation core.ControlOperation `json:"operation"`
	// State is one of the Command* states above.
	State string `json:"state"`
	// IdempotencyKey, when the caller supplied one: the same key converges on
	// the same command.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// Reason carries the refusal or failure cause for terminal states that
	// have one; empty otherwise.
	Reason  string `json:"reason,omitempty"`
	ActorID string `json:"actor_id,omitempty"`
	// RequestedAt is when the intent was accepted. DeliveredAt and SettledAt
	// carry the later phases' times, zero until they happened.
	RequestedAt time.Time `json:"requested_at,omitzero"`
	DeliveredAt time.Time `json:"delivered_at,omitzero"`
	SettledAt   time.Time `json:"settled_at,omitzero"`
	UpdatedAt   time.Time `json:"updated_at,omitzero"`
}

// CommandIDForRun derives the deterministic command identity for a keyed
// control request: the same (run, key) pair converges on the same command.
func CommandIDForRun(runID, idempotencyKey string) string {
	return runID + ":cmd:" + strconv.QuoteToASCII(idempotencyKey)
}
