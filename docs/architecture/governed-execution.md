# Governed execution and ambiguous outcomes

Implementation target: improvement review PR-06 and PR-07. This document
separates existing approval records from execution ownership. It does not
claim that the entire protocol is already implemented.

## Existing binding

The native tool pipeline authorizes each call and resolves policy before
requesting admission. Governed actions now store a versioned SHA-256 binding
of the tool name, account/project, run/call identity, side-effect declaration
and JSON arguments. Reusing the same action identity with different content
fails before execution. JSON map ordering is deterministic within this Go
encoding; it is not a cross-language canonical JSON specification. A digest
is not secrecy protection, and approval displays still need safe, redacted
argument evidence.

Existing actions without this binding do not inherit approval. The caller
must request a new approval. Tool implementation/configuration versions are
not present in the current tool Request; they must be resolved from trusted
registration before they can be added to the binding.

## Required execution protocol

1. Read the immutable action and verify the bound call and tenant.
2. Atomically transition ready to executing and create one durable execution
   operation. The database transition checks the expected action state,
   approval validity and immutable binding. No network call occurs inside
   the transaction.
3. Only the caller that received the newly acquired claim may execute.
   Replaying a claim answers its existing state; it does not grant another
   right to invoke the tool. A lost claim receipt sacrifices availability
   until recovery determines what occurred.
4. Carry the stable operation ID to targets that support scoped idempotency.
   Persist the remote receipt and observed outcome. Complete only with the
   matching owner token; stale owners cannot overwrite a newer local fact.
5. For a submitted operation, a network error is ambiguous unless the adapter
   can prove no effect occurred. Preserve unknown, not a retryable failure.
   A local cache or lease expiry cannot establish absence of remote effects.
6. A process crash after the claim, or after external success before local
   completion, never automatically returns the action to ready. Recovery
   first queries the target using a receipt or stable operation ID. A missing
   record after provider retention or environment rollback is not sufficient
   proof that retry is safe.
7. Approved human reconciliation records evidence and outcome; it is not an
   unconditional retry endpoint. No generic compensation is inferred from
   logs.

## Concurrent state changes

Approval, cancellation, dry-run completion, execution claim and completion
must all compare the expected state in the same database transaction as the
projection and idempotency record. A read followed by an unconditional write
is not a claim. An approval arriving after cancellation, rejection, expiry or
execution cannot revive the action. Approval deadlines use server time and
are rechecked after acquiring the database row lock.

Cancellation before a claim prevents execution. Cancellation after a claim
records intent and requests adapter-specific cancellation; it does not
prove remote termination and cannot erase a committed effect.

## Guarantee boundaries

Local owner tokens fence local writes. Only a target that checks fencing
can reject stale remote operations. An execution claim can prevent concurrent
initial dispatch without proving exactly-once effects across crashes.
Unmanaged external tools without query/idempotency support remain unknown
on ambiguous failure and require reconciliation.

## Acceptance evidence still required

- Real PostgreSQL concurrent claims produce exactly one execution owner.
- Approval/cancel/expiry races cannot revive terminal actions.
- Changing approved arguments produces zero external calls.
- Kill the worker after remote success and before local settlement: a
  cooperative target yields one effect, an uncooperative target remains
  unknown with no automatic replay.
- Completion by a stale owner is rejected, including after reconciliation.
