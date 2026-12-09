package temporal

import (
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	// SearchAttrRunID is the Temporal keyword search attribute carrying the
	// stable AgentOS run/plan/process identifier.
	SearchAttrRunID = "goagent.run_id"
	// SearchAttrLifecycleState is the Temporal keyword search attribute
	// reflecting the current durable lifecycle state.
	SearchAttrLifecycleState = "goagent.lifecycle_state"
)

// SearchAttributesForRun constructs the initial typed visibility attributes
// attached when starting a durable plan or process workflow.
func SearchAttributesForRun(runID, lifecycleState string) temporal.SearchAttributes {
	return temporal.NewSearchAttributes(
		temporal.NewSearchAttributeKeyKeyword(SearchAttrRunID).ValueSet(runID),
		temporal.NewSearchAttributeKeyKeyword(SearchAttrLifecycleState).ValueSet(lifecycleState),
	)
}

// lifecycleSearchAttributeSync keeps a workflow's visible lifecycle in sync with
// its durable state, deduplicating consecutive transitions so per-iteration
// no-op upserts do not bloat history. Both the plan and process workflows reuse
// it behind their own workflow.GetVersion marker.
type lifecycleSearchAttributeSync struct {
	enabled    workflow.Version
	runID      string
	lastSynced string
}

func newLifecycleSearchAttributeSync(enabled workflow.Version, runID string) *lifecycleSearchAttributeSync {
	return &lifecycleSearchAttributeSync{enabled: enabled, runID: runID}
}

// sync upserts the current lifecycle when it differs from the last synced one.
// Change-detection avoids no-op upserts on signal-only iterations bloating
// history; the upsert itself is best-effort and never fails the run.
func (s *lifecycleSearchAttributeSync) sync(ctx workflow.Context, lifecycle string) {
	if lifecycle == s.lastSynced {
		return
	}

	syncLifecycleSearchAttributes(ctx, s.enabled, s.runID, lifecycle)
	s.lastSynced = lifecycle
}

// syncLifecycleSearchAttributes upserts the visibility attributes that keep a
// durable plan/process observable by lifecycle state:
//
//	temporal workflow list -q "goagent.run_id='plan-<id>' AND goagent.lifecycle_state='blocked'"
//
// UpsertSearchAttributes is merge semantics — the lifecycle_state key reflects
// the current lifecycle while other keys are left untouched. Guarded by a
// workflow.GetVersion marker because it emits history events; executions started
// before the marker replay without the calls. Visibility is best-effort: a
// failed upsert (e.g. an unregistered key) must not fail the run.
func syncLifecycleSearchAttributes(ctx workflow.Context, enabled workflow.Version, runID, lifecycleState string) {
	if enabled < 1 {
		return
	}

	if err := workflow.UpsertTypedSearchAttributes(ctx,
		temporal.NewSearchAttributeKeyKeyword(SearchAttrRunID).ValueSet(runID),
		temporal.NewSearchAttributeKeyKeyword(SearchAttrLifecycleState).ValueSet(lifecycleState),
	); err != nil {
		workflow.GetLogger(ctx).Warn("failed to upsert lifecycle search attributes", "error", err)
	}
}
