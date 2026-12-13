# ADR: Environment contract — joint version manifest, lease, and readiness evidence

Status: accepted (contract stage). Implements the environment half of the
master plan's batch order (“核心语义与环境所有权/恢复 ADR、双 backend 契约和
Substrate/env 联合版本清单”) and the architecture document's §3.3/§3.1 rules.
The provider integration itself (Substrate Control API, env guest modules)
belongs to the reference-application batch; this document freezes what the
core plane records, validates, and refuses.

## What the core owns, and what it does not

The environment is **declared, never assumed**. A run without an environment
declaration runs in its backend's own execution context — sandboxed execution
is an explicit `RunSpec.Environment`, not a default the platform infers.

Per the master plan (§3.3.1), the core plane does not build images, run
dependency resolvers, or provision environments. It owns three facts and
nothing else:

| Fact | Authority | Core's role |
| --- | --- | --- |
| What the environment must be (versions) | the joint version manifest | validate at acceptance; fingerprint; carry in the dispatch outbox |
| Which attempt used which environment | the lease, per attempt | record provider ref + actor identity + fingerprint; refuse unbindable leases |
| Whether the environment was admitted | readiness evidence | validate the proof's shape; never manufacture it |

Preparation, checks, and provider calls live in the reference application's
provider. The core records their outcomes and refuses incoherent ones.

## The joint version manifest (`agentos/control.EnvironmentManifest`)

One reference identifies the whole preparation. Every version-bearing input
is pinned in the same structure: image digest, template UID **and** version,
golden tag, runtime, volume layout, preparation/check tooling version, and
the policy reference.

Two rules are load-bearing:

- **Only a digest is a version.** `ImageDigest` must be `sha256:<64 hex>`.
  A floating tag resolves to whatever it points at today; the manifest
  refuses it. A template UID without its version is the same unpinnedness
  and is refused with it.
- **The fingerprint is the binding.** `Fingerprint()` hashes the pinned
  fields in versioned JSON with escaped strings: the same manifest always
  fingerprints equal regardless of declaration order. Field separators in
  values cannot alias another manifest. Invalid manifests have no fingerprint.
  Version 2 replaces the ambiguous line-based version 1 encoding; old proofs
  must be reissued rather than automatically migrated. Readiness proofs bind
  to the fingerprint — proof about one version is never proof about another.

Acceptance (`Router.Start`) validates a declared environment **before** the
dispatch outbox row is written: a refused acceptance owes nothing, not even a
redrive.

## The lease (`agentos/control.EnvironmentLease`)

`Run ≠ AX Task ≠ Substrate Actor` (master plan §3.3.1). The lease is the
durable association between **one dispatch attempt** and its environment:

- `AttemptID` binds the lease to a dispatch, attempt by attempt — never to
  “the run” by guesswork, because a re-driven run may see several
  environments across attempts.
- `Provider` names the environment provider; `ActorRef` + `ServerUID`
  identify the provider-side resource. The server UID is what makes a
  same-named recreated actor a *different* resource: deletion and ownership
  operations use it as a precondition so a recreated resource is never
  mistaken for the leased one.
- `ConfigFingerprint` records which manifest the environment was accepted
  against.
- States: `pending → ready → released`. Releasing an environment does not
  undo external effects already committed — the lease records what ran; it
  does not retract it (architecture §3.3: destroying the process is not
  revoking committed side effects).

Creating the actor is the provider's job; a lost creation receipt is
resolved by Get-and-verify, and `AlreadyExists` is never sufficient proof
that *this* request succeeded (master plan §3.3.1). Those are provider
obligations this contract records, not core-plane behaviors.

## Readiness evidence (`agentos/control.EnvironmentReadiness`)

A golden snapshot or a provider readiness endpoint is an **input** to the
proof, never a substitute for it (master plan §3.3.2: warmed ≠ complete;
official env's `/readyz` proves only that a handler is serving). The record
carries:

- the environment it proves, and the **config fingerprint** it was checked
  against;
- an `Evidence` kind: `verified` (the platform ran the check and observed
  the outcome) or `self-reported` (the provider asserted it). A
  self-reported fact is recorded as an assertion and never presented as
  verified — the same distinction the architecture document applies to
  backend self-reported versions (§3.1).
- named checks with required/pass flags. `Ready()` requires a valid,
  **verified** record with at least one required check, all of which passed.
  Self-reported records and empty/optional-only sets never admit execution.
  `Validate` refuses a verified record whose required checks did not all pass
  as a contradiction. Providers must additionally bind the proof to the
  expected environment, manifest, and complete required-check definition;
  validating a caller's shape is not independent verification.

## What this contract deliberately does not do

- No image building, dependency resolution, or template management in core
  (master plan §3.3.2 — “核心不建设通用依赖解析器或镜像构建平台”).
- No MCP wiring inside environments; when needed, the reference path uses
  the guest's public process/files modules first.
- No multi-tenant production guarantees for the Substrate path: the first
  Kubernetes reference integration is a controlled integration with
  acceptance criteria, not a default substrate.

## Verification

The contract's refusal rules are executable:
`agentos/control/environment_test.go` (unpinned manifest, half-pinned
template, non-canonical fingerprint, overclaiming readiness),
`internal/usecase/agentosruntime/run_command_test.go`
(acceptance refuses an unpinned environment before any dispatch or outbox
row; a pinned one dispatches).
