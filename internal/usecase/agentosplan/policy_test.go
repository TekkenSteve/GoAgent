package agentosplan

import (
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
)

func TestEvaluateContinuationPolicy(t *testing.T) {
	t.Parallel()

	decision := EvaluateContinuationPolicy(agentos.PlanPolicy{
		ContinueAsNewEvents: 3,
		MaxHistoryEvents:    10,
	}, ContinuationSnapshot{AppliedTransitions: 3})
	if !decision.ShouldContinue || decision.Reason != "continue_as_new_events" {
		t.Fatalf("decision = %#v", decision)
	}

	decision = EvaluateContinuationPolicy(agentos.PlanPolicy{
		MaxHistoryEvents: 5,
	}, ContinuationSnapshot{HistoryEvents: 5})
	if !decision.ShouldContinue || decision.Reason != "max_history_events" {
		t.Fatalf("decision = %#v", decision)
	}

	decision = EvaluateContinuationPolicy(agentos.PlanPolicy{
		ContinueAsNewEvents: 3,
	}, ContinuationSnapshot{AppliedTransitions: 2})
	if decision.ShouldContinue {
		t.Fatalf("decision = %#v", decision)
	}

	decision = EvaluateContinuationPolicy(agentos.PlanPolicy{}, ContinuationSnapshot{ContinueAsNewSuggested: true})
	if !decision.ShouldContinue || decision.Reason != "server_suggested" {
		t.Fatalf("decision = %#v", decision)
	}
}

func TestEvaluateIterationPolicy(t *testing.T) {
	t.Parallel()

	decision := EvaluateIterationPolicy(agentos.PlanPolicy{
		MaxIterations: 2,
	}, IterationSnapshot{Iterations: 3})
	if !decision.ShouldFail || decision.Reason != "max_iterations" {
		t.Fatalf("decision = %#v", decision)
	}

	decision = EvaluateIterationPolicy(agentos.PlanPolicy{
		MaxIterations: 2,
	}, IterationSnapshot{Iterations: 2})
	if decision.ShouldFail {
		t.Fatalf("decision = %#v", decision)
	}
}

func TestBudgetExceeded(t *testing.T) {
	t.Parallel()

	policy := agentos.PlanPolicy{BudgetCents: 100}
	if BudgetExceeded(policy, agentos.PlanBudgetUsage{SpentCents: 100}) {
		t.Fatal("budget should not be exceeded at the exact limit")
	}

	if !BudgetExceeded(policy, agentos.PlanBudgetUsage{SpentCents: 101}) {
		t.Fatal("budget should be exceeded above the limit")
	}

	tokenPolicy := agentos.PlanPolicy{TokenBudget: 1000}
	if BudgetExceeded(tokenPolicy, agentos.PlanBudgetUsage{SpentTokens: 1000}) {
		t.Fatal("token budget should not be exceeded at the exact limit")
	}

	if !BudgetExceeded(tokenPolicy, agentos.PlanBudgetUsage{SpentTokens: 1001}) {
		t.Fatal("token budget should be exceeded above the limit")
	}

	// Either axis trips on its own, even when the other axis is far under.
	dual := agentos.PlanPolicy{TokenBudget: 1000, BudgetCents: 100}
	if !BudgetExceeded(dual, agentos.PlanBudgetUsage{SpentTokens: 2000, SpentCents: 1}) {
		t.Fatal("token axis should trip the guard on its own")
	}

	if !BudgetExceeded(dual, agentos.PlanBudgetUsage{SpentTokens: 1, SpentCents: 200}) {
		t.Fatal("cents axis should trip the guard on its own")
	}

	if BudgetExceeded(dual, agentos.PlanBudgetUsage{SpentTokens: 1000, SpentCents: 100}) {
		t.Fatal("neither axis should trip the guard at or under both limits")
	}
}

func TestBudgetExceededReason(t *testing.T) {
	t.Parallel()

	tokenReason := BudgetExceededReason(
		agentos.PlanPolicy{TokenBudget: 500},
		agentos.PlanBudgetUsage{SpentTokens: 600},
	)
	if tokenReason != "plan budget exceeded: spent 600 tokens exceeds budget 500 tokens" { //nolint:gosec // budget reason string, not a credential
		t.Fatalf("token reason = %q", tokenReason)
	}

	centsReason := BudgetExceededReason(
		agentos.PlanPolicy{BudgetCents: 50},
		agentos.PlanBudgetUsage{SpentCents: 60},
	)
	if centsReason != "plan budget exceeded: spent 60 cents exceeds budget 50 cents" {
		t.Fatalf("cents reason = %q", centsReason)
	}
}

// assertDeadlinePolicy checks the four corners of a plan deadline predicate:
// not expired just before the deadline, expired at the deadline, no deadline
// configured (never expires), and no anchor time (never expires).
func assertDeadlinePolicy(t *testing.T, policy agentos.PlanPolicy, anchor time.Time, timedOut func(agentos.PlanPolicy, time.Time, time.Time) bool) {
	t.Helper()

	if timedOut(policy, anchor, anchor.Add(9*time.Second)) {
		t.Fatal("plan should not time out before the configured deadline")
	}

	if !timedOut(policy, anchor, anchor.Add(10*time.Second)) {
		t.Fatal("plan should time out at the configured deadline")
	}

	if timedOut(agentos.PlanPolicy{}, anchor, anchor.Add(time.Hour)) {
		t.Fatal("plan without deadline policy timed out")
	}

	if timedOut(policy, time.Time{}, anchor.Add(time.Hour)) {
		t.Fatal("plan without anchor time timed out")
	}
}

func TestPlanTimedOut(t *testing.T) {
	t.Parallel()

	startedAt := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)

	assertDeadlinePolicy(t, agentos.PlanPolicy{TimeoutSeconds: 10}, startedAt, PlanTimedOut)
}

func TestPlanBlockedTimedOut(t *testing.T) {
	t.Parallel()

	blockedAt := time.Date(2026, 6, 20, 12, 0, 0, 0, time.UTC)

	assertDeadlinePolicy(t, agentos.PlanPolicy{ApprovalTimeoutSeconds: 10}, blockedAt, PlanBlockedTimedOut)
}

func TestPlanBlockedTimeoutReason(t *testing.T) {
	t.Parallel()

	got := PlanBlockedTimeoutReason(agentos.PlanPolicy{ApprovalTimeoutSeconds: 30})
	want := "plan approval timed out after 30 seconds"

	if got != want {
		t.Fatalf("reason = %q, want %q", got, want)
	}
}
