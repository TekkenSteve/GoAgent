# Multi-Agent Collaboration Patterns — Architecture Decision & User-Space Guide

> **Status**: Accepted ADR (Architecture Decision Record)  
> **Decision**: Multi-agent collaboration patterns (Specialist Teams, Orchestrator–Worker, Blackboard, Swarm/Handoff, Debate) **stay in user space** — in host applications, standalone SDK/recipe libraries, or external `BackendRef` orchestrators — and are **not** embedded into GoAgent's control-plane kernel.  
> **Alignment**: Strictly adheres to GoAgent's control-plane boundaries ([`AGENTS.md`](../../AGENTS.md)), external runtime contract ([`external-backend-contract.md`](external-backend-contract.md)), and public API surface discipline ([`docs/versioning.md`](../versioning.md)).

---

## 1. Architecture Decision: Why Patterns Do Not Belong in the Kernel

GoAgent is an **AgentOS Control Plane** (analogous to an OS kernel or Kubernetes control plane): it owns durable execution, human-in-the-loop approvals, MCP/Skill governance, ReBAC/RLS tenant isolation, immutable audit ledgers, and metering facts.

We explicitly rejected adding a built-in pattern engine (`agentos/pattern/`), pattern REST routes (`/v1/agentos/patterns`), or pattern-specific database task queues / context-folding state machines to GoAgent's kernel for four reasons:

1. **Avoid repeating `/v1/templates` and the retired native ReAct engine**: Multi-agent collaboration paradigms evolve rapidly. Hosting opinionated orchestration loops, registries, or pattern-lifecycle state machines inside the control plane recreates the exact maintenance trap that led GoAgent to retire its legacy native framework and `/v1/templates`.
2. **OS Kernel vs. User Space**: Linux does not ship a microservice Saga registry inside the kernel; Kubernetes does not hardcode team-collaboration templates inside `kube-apiserver`. Likewise, GoAgent's kernel should never know about `blackboard`, `swarm`, `debate`, or `orchestrator`.
3. **Ecosystem interoperability**: External runtimes (LangGraph, Google ADK, OpenAI Agents SDK, CrewAI, or custom Python/Go/TypeScript services) already provide rich internal collaboration loops. GoAgent's value is wrapping **any** of them behind `BackendRef` with Temporal durability, approvals, tool/skill governance, budgets, and fail-closed tenant isolation.
4. **Public API & schema discipline**: Everything under `agentos/` is a semver-governed public contract (`docs/api-surface/`), and every new database table adds permanent migration, RLS, and operational overhead. Speculative "kernel primitives" created only to support one pattern (such as a Postgres `SKIP LOCKED` blackboard queue or in-memory SSE broker) bloat the control plane and duplicate primitives GoAgent already owns (`Artifact`, `Ledger`, `ResourceProjection`, `PlanDeltaSpec`).

---

## 2. Control-Plane Primitives Available to Any User-Space Pattern

Any user-space orchestrator or external backend running on GoAgent automatically inherits these orthogonal, pattern-agnostic primitives:

| Control-Plane Capability | Existing GoAgent Primitive | Source |
| --- | --- | --- |
| Single durable agent execution | `RunSpec`, `RunSupervisorWorkflow`, `BackendRef` (`http` / `grpc` / `dsh`) | `agentos/control/types.go`, `agentos/temporal/run_supervisor.go` |
| Durable multi-backend DAG | `RunPlanSpec`, `PlanNodeSpec`, `PlanWorkflow` | `agentos/control/plan.go`, `agentos/temporal/plan_workflow.go` |
| Runtime dynamic graph expansion | `PlanDeltaSpec`, `ArtifactKindPlanDelta`, `ApplyDelta`, `EvaluatePlanExpansion` | `internal/usecase/agentosplan/delta.go`, `internal/usecase/agentosplan/expansion.go` |
| Fan-in convergence strategies | `PlanJoinAll`, `PlanJoinAny`, `PlanJoinFirst` | `agentos/control/plan.go` |
| Global execution guardrails | `PlanPolicy` (`MaxNodes`, `MaxDepth`, `MaxExpansions`, `MaxIterations`, `TokenBudget`, `BudgetCents`, `TimeoutSeconds`, `ApprovalTimeoutSeconds`) | `agentos/control/plan.go` |
| Pinned execution environments & evidence provenance | `EnvironmentManifest`, `EvidenceKind` (`verified` vs `self-reported`) | `agentos/control/environment.go` |
| Long-lived business process, audit & batching | `ProcessWorkflow`, hash-chained `Ledger`, `GovernedAction`, `Workset`, `ResourceProjection` | `agentos/process/{process,ledger,action,batch,projection}.go` |
| Topology & tool-level human approvals | `PlanApprovalGate`, `GovernedAction`, IM interactive approval cards | `agentos/control/plan.go`, `docs/architecture/im-center.md` |
| Tenant authz, MCP & Skill governance | OpenFGA (`core.Authorizer`), `MCPProfile`, `Skill Hub` (`.agpkg` + CoW sync), full-table InitPlan RLS | `docs/architecture/{openfga-authz,mcp-hub,skill-hub,rls-tenant-isolation}.md` |

### Temporal Durability Hardening (Landed Foundation)

To ensure long-running multi-agent workloads (whether fan-out `PlanWorkflow`s, multi-day `RunSupervisorWorkflow`s, or long-lived `ProcessWorkflow`s) operate safely within Temporal's physical limits, the control plane enforces:

- **Safepoint-gated Continue-As-New**: `PlanWorkflow` never cancels in-flight Nexus node runs when rolling history via Continue-As-New.
- **Byte-size & event-count awareness**: `PlanWorkflow`, `ProcessWorkflow`, and `RunSupervisorWorkflow` honor `workflow.GetContinueAsNewSuggested(ctx)` alongside deterministic event thresholds.
- **Nexus concurrency ceiling**: Nexus-backed `PlanWorkflow` dispatch is capped at `25` concurrent in-flight operations (staying below Temporal's hard 30 in-flight Nexus Operations limit).
- **Zero-loss signal draining**: `ProcessWorkflow` drains buffered signals and controls before calling Continue-As-New.

---

## 3. User-Space Composition Cookbook

Host applications, independent SDK packages, and external backends can implement common multi-agent collaboration patterns **without modifying a single line of GoAgent's kernel**:

| Collaboration Pattern | Recommended User-Space Realization on GoAgent | Why It Works Cleanly |
| --- | --- | --- |
| **Specialist Fan-Out / Map-Reduce** | Host app constructs a `RunPlanSpec` with parallel `PlanNodeSpec`s (targeting distinct `BackendRef`s + `mcp_profile_id`s), structured `InputMapping`, and a downstream synthesizer node using `PlanJoinAll` / `PlanJoinAny` / `PlanJoinFirst`. | Native Temporal parallelism, per-node retries/timeouts, typed artifact passing, and global `PlanPolicy` budget cap. |
| **Orchestrator–Worker (Dynamic Planning)** | Planner node runs on any LLM backend and outputs an `ArtifactKindPlanDelta` containing a `PlanDeltaSpec`. `PlanWorkflow` validates the delta against `PlanPolicy` (`MaxNodes`, `MaxDepth`, `MaxExpansions`, `BudgetCents`) and expands the DAG durably. | Dynamic runtime topology without giving up replay determinism, audit traces, or budget enforcement. |
| **Mid-Flight Strategy Switching / Hybrid Composition** | Host app (or an orchestrator node) transitions from Phase A to Phase B by emitting a `PlanDeltaSpec` at any node boundary or `PlanApprovalGate`, or by routing a sub-stage to a different external `BackendRef`. | No kernel-level pattern registry or transition engine needed; existing DAG boundaries act as natural safepoints. |
| **Iterative Critique / Debate** | Bounded cycles expressed via `PlanDeltaSpec` constrained by `PlanPolicy.MaxIterations`, passing structured round summaries via `ArtifactRef` and recording auditable milestones in `Process` `Ledger`. | Hard iteration and cost ceilings enforced by the control plane; failed rounds never lose prior artifacts. |
| **Swarm / Handoff / Blackboard** | Run the inner high-frequency coordination loop inside a dedicated external backend service (e.g., LangGraph, Google ADK, OpenAI Agents SDK, or a domain-specific worker backed by the host app's own state store) registered as a `BackendRef` (`http` or `grpc`). Use GoAgent for outer durability (`Run` / `Plan` / `Process`), high-risk tool gating (`POST /v1/agentos/mcp/profiles/{profile_id}/evaluate` → `GovernedAction`), `Skill Hub` delivery, and tenant audit. | High-frequency agent handoffs stay low-latency inside the runtime designed for them, while governance, approvals, crash recovery, and tenant isolation stay centralized in GoAgent. |

---

## 4. Guardrails for Any Future Control-Plane Additions

If a real host application later demonstrates a **pattern-agnostic** gap in the control plane (for example, an enterprise Agent Registry / `AgentProfile` catalog directly consumed by `RunSpec` and `PlanNodeSpec` for versioned specs and A2A `AgentCard` discovery), it must satisfy all three criteria before entering `agentos/`:

1. **Pattern-agnostic by construction**: Useful equally to single-agent runs, static DAGs, and external orchestrators, with zero delegation-mode or collaboration-pattern fields.
2. **End-to-end runtime consumer**: Wired into actual `Run` / `Plan` execution or governance paths — never standalone speculative CRUD tables.
3. **Zero duplicate storage**: Never introduces a parallel state store, queue, or pub/sub mechanism where `Temporal`, `Artifact`, `Ledger`, or external infrastructure already owns that responsibility.
