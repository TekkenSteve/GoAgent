package app

import (
	"context"
	"fmt"
	"time"

	"github.com/TekkenSteve/GoAgent/internal/usecase/agentosaction"
	"github.com/TekkenSteve/GoAgent/pkg/jobgroup"
	"github.com/TekkenSteve/GoAgent/pkg/logger"
)

// approvalExpirySweepInterval is how often the governed-action approval
// expiry loop runs. The sweep query is bounded and the projection table is
// small, so a short interval keeps deadline enforcement tight without making
// the loop a load factor.
const approvalExpirySweepInterval = 10 * time.Second

// startAgentOSApprovalExpirySweepForComponents resolves the action runtime
// the temporal components own and starts the sweep on it, so Run stays a
// one-line start while nil components (in-process deployments without the
// platform plane) start nothing.
func startAgentOSApprovalExpirySweepForComponents(parent context.Context, l *logger.Logger, components *temporalComponents) func() {
	if components == nil {
		return func() {}
	}

	return startAgentOSApprovalExpirySweep(parent, l, components.approvalExpiry)
}

// startAgentOSApprovalExpirySweep runs the approval-expiry loop for governed
// actions and returns the function that stops it, so Run reads as "start,
// defer stop" like every other component it owns. A nil runtime (deployments
// without the platform plane) starts nothing: there is nothing to expire.
//
// The loop is the system half of ApprovalTimeoutSeconds. Without it a
// governed action that nobody answers blocks forever, which is a governance
// bypass, not a gate.
func startAgentOSApprovalExpirySweep(parent context.Context, l *logger.Logger, actions *agentosaction.Runtime) func() {
	if actions == nil {
		return func() {}
	}

	sweeper := newApprovalExpirySweeper(l, actions)

	jobs := jobgroup.New(parent, jobgroup.WithObserver(jobObserver{component: "approval expiry", logger: l}))

	jobs.Go("approval-expiry", sweeper.Run)

	return func() {
		stopJobGroup(l, jobs)
	}
}

// approvalExpirySweeper resolves governed-action approvals whose deadline
// passed. A failing pass is logged and retried on the next tick: expiry is a
// liveness concern, and stopping the loop because one pass failed would turn
// a transient database error into permanent governance bypass.
type approvalExpirySweeper struct {
	logger  *logger.Logger
	actions *agentosaction.Runtime
}

func newApprovalExpirySweeper(l *logger.Logger, actions *agentosaction.Runtime) *approvalExpirySweeper {
	return &approvalExpirySweeper{logger: l, actions: actions}
}

// Run sweeps until the context is canceled.
func (s *approvalExpirySweeper) Run(ctx context.Context) error {
	ticker := time.NewTicker(approvalExpirySweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			s.sweepOnce(ctx)
		}
	}
}

func (s *approvalExpirySweeper) sweepOnce(ctx context.Context) {
	expired, err := s.actions.ExpirePendingApprovals(ctx, time.Now().UTC())
	if err != nil {
		s.logger.Error(fmt.Errorf("app - approval expiry - sweep: %w", err))

		return
	}

	if len(expired) > 0 {
		s.logger.Info("app - approval expiry - canceled %d expired approval(s)", len(expired))
	}
}
