// Package platform provides composable facades over the AgentOS control and
// process planes for host applications.
package platform

import (
	"github.com/TekkenSteve/GoAgent/agentos/control"
	"github.com/TekkenSteve/GoAgent/agentos/process"
)

// ControlPlane composes run routing and durable DAG plan orchestration for
// hosts that need only agent execution control.
type ControlPlane interface {
	control.Runtime
	control.PlanRuntime
}

// GovernancePlane composes durable processes, the tamper-evident ledger, and
// approval-gated actions for hosts that need governance without batch worksets.
type GovernancePlane interface {
	process.Runtime
	process.LedgerRuntime
	process.GovernedActionRuntime
}

// WorksetPlane composes bounded batch worksets and resource projections.
type WorksetPlane interface {
	process.BatchRuntime
	process.ProjectionRuntime
}

// Runtime is the full AgentOS platform facade composing ControlPlane,
// GovernancePlane, and WorksetPlane. Prefer accepting the narrowest plane
// interface your component needs.
type Runtime interface {
	ControlPlane
	GovernancePlane
	WorksetPlane
}
