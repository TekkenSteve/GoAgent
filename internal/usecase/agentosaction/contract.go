// Package agentosaction implements governed AgentOS action use cases.
package agentosaction

import (
	"context"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/process"
)

// Store persists governed action specs and latest lifecycle projections.
type Store interface {
	CreateAction(ctx context.Context, spec *agentos.GovernedActionSpec, status *agentos.GovernedActionStatus) (agentos.GovernedActionStatus, bool, error)
	GetAction(ctx context.Context, ref agentos.ActionRef) (agentos.GovernedActionSpec, agentos.GovernedActionStatus, bool, error)
	ListActions(ctx context.Context, scope *agentos.ActionScope) ([]agentos.GovernedActionStatus, error)
	UpdateActionStatus(ctx context.Context, expected, status *agentos.GovernedActionStatus, idempotencyKey string) (agentos.GovernedActionStatus, error)
	// ReplayActionStatus returns the status a prior idempotent status update
	// recorded, and whether one exists under that key. Transitions consult
	// it before their state preconditions: a replayed transition answers
	// with what it recorded instead of failing because the action moved on.
	ReplayActionStatus(ctx context.Context, ref agentos.ActionRef, idempotencyKey string) (agentos.GovernedActionStatus, bool, error)
	// ListActionsApprovalExpired returns actions still waiting for approval
	// past their configured deadline, across tenants: the expiry sweep is a
	// system concern, not a tenant query. The status is the one the deadline
	// is anchored on — its UpdatedAt is when the action entered
	// waiting_approval.
	ListActionsApprovalExpired(ctx context.Context, now time.Time) ([]ExpiredApproval, error)
	// ExpireApproval cancels one expired action conditionally: the write
	// applies only if the action still waits for approval past its deadline,
	// so a concurrent human decision always wins over the sweep. It reports
	// whether this call applied the transition; a replay of the same
	// idempotency key reports the stored status with applied=true.
	ExpireApproval(ctx context.Context, spec *agentos.GovernedActionSpec, expected, status *agentos.GovernedActionStatus, idempotencyKey string) (agentos.GovernedActionStatus, bool, error)
}
