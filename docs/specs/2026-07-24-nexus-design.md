# Nexus — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/nexus`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Cloud, Nexus & OpenTelemetry" (Nexus rows) + top-gap #6
**Build order:** After `workflow-design.md` WF-5 (which adds the `:start_nexus_operation` outbound
stage). Pairs with `otel-design.md` OT-1.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| NX-1 | No operation-handler abstraction (`WorkflowRunOperationHandler` equivalent) | High | No |
| NX-2 | No typed, versioned operation token | High | **Yes** (token format changes) |
| NX-3 | No link converter for caller/callee history cross-linking | High | No |
| NX-4 | No callback-race protection or single-start guard | High | No |

## Current state

`Temporal.Nexus` is a two-callback behaviour:

```elixir
# apps/temporal_nexus/lib/temporal/nexus.ex:4
@callback execute(operation :: String.t(), input :: term(), Context.t()) :: ...
@callback cancel(operation :: String.t(), operation_token :: String.t(), Context.t()) :: ...
```

Everything above that is the user's problem. `Temporal.Worker.Executor.Nexus` handles the task
mechanics — `complete_async/4` (`executor/nexus.ex:115`), `operation_token/1` (`:235`) — but there
is no abstraction for the overwhelmingly common case: *a Nexus operation backed by a Workflow.*

Existing coverage is 14 tests, all Endpoint CRUD. Zero coverage of operation cancellation or
token/link semantics, because those capabilities do not exist. TS has ~100 integration tests across
handler, caller, cancellation, timeout, and codec-error scenarios.

**What this SDK already does better and must keep:** full Endpoint administration against the
OperatorService — create, get, update with optimistic concurrency, delete, paginate.
`packages/nexus` has no client-facing endpoint-registration surface at all.

## NX-1 — Workflow-backed operation handler

### Design

Add `Temporal.Nexus.WorkflowRunOperation`, which turns "this Nexus operation starts a Workflow and
completes when the Workflow completes" from ~100 lines of user-written token and callback plumbing
into a declaration:

```elixir
defmodule MyService do
  use Temporal.Nexus.Service, name: "my-service"

  operation "provision",
    workflow: ProvisionWorkflow,
    workflow_id: &"provision-#{&1.tenant_id}",
    task_queue: "provisioning"
end
```

The generated handler:

1. Starts the Workflow with the operation input as arguments, attaching the Nexus completion
   callback so the server delivers the result when the Workflow finishes.
2. Returns an async operation response carrying the token from NX-2.
3. Implements `cancel/3` by cancelling the backing Workflow — which is what makes Nexus operation
   cancellation work at all today, since the current `cancel/3` callback has no way to find what to
   cancel.

`workflow_id` accepts a function of the input so the caller controls idempotency, which is what
makes NX-4's single-start guard usable.

The raw two-callback behaviour stays supported for operations that are not Workflow-backed.

## NX-2 — Typed, versioned operation token

### Design

The operation token is the only state carried between a Nexus start and its later cancel or
completion. Today it is an opaque string with no defined structure, so a handler cannot reliably
recover what to act on.

Define it explicitly, mirroring the cross-SDK format:

```elixir
%Temporal.Nexus.OperationToken{
  version: 1,
  type: :workflow_run,
  namespace: String.t(),
  workflow_id: String.t()
}
```

Serialized as base64url-encoded JSON — matching the format other SDKs emit and parse, so a Nexus
operation can cross an SDK boundary. Note it deliberately does **not** carry `run_id`: a token that
pins a run cannot survive continue-as-new, and Workflow-backed operations must.

Decoding rules:

* Unknown `version` → `{:error, :unsupported_token_version}`, never a guess.
* Malformed token → `{:error, :invalid_token}`, surfaced as a `BAD_REQUEST` handler error so the
  caller sees a non-retryable failure rather than an infinite retry.

### Compatibility

Breaking for any deployed operation with in-flight tokens. Pre-1.0 and the current format is
undefined, so there is nothing well-formed to preserve. Flag it in the changelog for anyone running
Nexus in production today.

## NX-3 — Link converter

### Design

Nexus links are what make a caller's Workflow history point at the callee's and vice versa. Without
them, a cross-namespace Nexus call is a dead end in the UI — you can see that an operation was
invoked but cannot navigate to what served it.

Add `Temporal.Nexus.Link`:

* `to_link/1` — a `WorkflowEvent` reference to a `nexus.Link` with the
  `temporal://` URL scheme other SDKs parse.
* `from_link/1` — the inverse, tolerating unknown link types by returning `nil` rather than raising.
  A future link type must not break an existing handler.

Wire into the handler path so that starting a Workflow-backed operation attaches the caller's link
to the started Workflow, and the operation response carries a link back to it.

## NX-4 — Callback race and single-start guard

### Design

Two concrete races, both of which produce wrong results today.

**Callback race.** A Workflow can complete *before* the Nexus start response is returned to the
server. The completion callback then fires against an operation the server does not yet know about,
and the result is dropped. Handle it the way `sdk-core` does: when the backing Workflow is already
complete at start time, return a **synchronous** operation result rather than an async token. The
check is "did the start call return an already-closed execution," which the start response tells us
directly.

**Single-start guard.** A retried Nexus start request must not start a second Workflow. Use
`WorkflowIdConflictPolicy: USE_EXISTING` on the start call, so a retry attaches to the existing
execution instead of failing or duplicating. This is why NX-1 requires a deterministic `workflow_id`
derived from the input — a random ID makes the guard impossible.

Together these are the difference between a Nexus operation that is correct under retry and one that
silently duplicates work.

## Public API

```elixir
use Temporal.Nexus.Service, name: "my-service"
operation "name", workflow: Mod, workflow_id: fun, task_queue: "q"

Temporal.Nexus.OperationToken.encode/1
Temporal.Nexus.OperationToken.decode/1
Temporal.Nexus.Link.to_link/1
Temporal.Nexus.Link.from_link/1
```

## Test plan

Current Nexus coverage is Endpoint CRUD only. This adds the operation-semantics coverage that does
not exist:

* Workflow-backed operation starts the Workflow with correct input, ID, and task queue.
* Async response carries a decodable token.
* `cancel/3` cancels the backing Workflow.
* Token round-trips; unknown version and malformed input produce the specified errors.
* Token survives continue-as-new of the backing Workflow.
* Links attach in both directions and appear in both histories.
* Unknown link type returns `nil` rather than raising.
* Already-complete Workflow at start time returns a synchronous result, not a token.
* Duplicate start request attaches to the existing Workflow — assert exactly one execution.
* Codec errors in Nexus input/output surface as handler errors with the right retry behavior.

Integration coverage against a live server is required for the link and callback-race cases — they
depend on server-side behavior a mock cannot reproduce. Enabled by `testing-design.md` TE-1.

## Dependencies

```
workflow-design.md (WF-5)
  └─> NX-1 (:start_nexus_operation outbound stage for header injection)

testing-design.md (TE-1)
  └─> NX-3, NX-4 (live-server integration tests)

NX-1, NX-2 ──> otel-design.md OT-1 (Nexus spans need the handler abstraction to hook)
```

## Out of scope

* Changing the Endpoint administration surface, which is already ahead of TS.
* Nexus operations backed by anything other than a Workflow (the raw behaviour covers those).
