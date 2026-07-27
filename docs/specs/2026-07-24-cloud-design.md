# Cloud — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/cloud`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Cloud, Nexus & OpenTelemetry" (Cloud row)
**Build order:** After `client-design.md` CL-1 and CL-5, both of which this reuses rather than
reimplements.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| CD-1 | No configurable retry interceptor | Medium | No |
| CD-2 | No scoped deadline / cancellation / metadata propagation | Medium | No |
| CD-3 | No channel-args or keepalive surface | Medium | No |

## Current state

`Temporal.Cloud.Client` is a thin gRPC client: `connect/1`, `rpc/5` (`cloud/client.ex:39`),
`close/1`. Above it sits a full resource-module layer — `Namespaces`, `Users`, `ApiKeys`,
`ServiceAccounts`, `ConnectivityRules`, `CustomRoles`, `NexusEndpoints`, `Account` — plus
`Service.await/3`, a poll-to-terminal-state helper.

**This app is ahead of TS, not behind.** TS's `packages/cloud` exposes only the raw generated
`cloudService` client with no resource layer and no `await` equivalent. The three gaps below are
connection-level plumbing, not missing functionality.

Coverage is 10 mocked unit tests, including one that regex-scans every RPC declaration against the
generated stub. TS's 3 tests require live Cloud credentials and are skipped otherwise — so this
suite is, as the comparison notes, arguably more useful in CI than TS's.

## CD-1 — Retry

### Design

Reuse `Temporal.Client.RetryInterceptor` from `client-design.md` CL-1. Do not write a second one.

Cloud Ops API operations are long-running control-plane calls where transient `:unavailable` is
common, so the default is the same shape as the main client's. Two Cloud-specific adjustments:

* `:resource_exhausted` retries with a longer initial interval (Cloud rate limits are per-account and
  a tight retry makes them worse).
* Mutating operations (`Create*`, `Delete*`, `Update*`) retry **only** when they carry an async
  operation ID, which the Cloud API uses for idempotency. Without one, a retried create can
  duplicate a namespace or an API key — a materially worse outcome than a surfaced error.

That second rule is the one worth care: the retry classification must be per-RPC, not global.

### Test plan

* Retryable and non-retryable codes behave as specified.
* A mutating RPC without an async operation ID does not retry.
* A mutating RPC with one does.
* `:resource_exhausted` uses the longer interval.

## CD-2 — Scoped deadlines, cancellation, and metadata

### Current state

`rpc/5` accepts per-call options but there is no way to scope a deadline, a cancellation, or a
metadata set across several calls. `Service.await/3` polls to a terminal state with no caller-facing
way to bound the whole operation.

### Design

```elixir
Temporal.Cloud.Client.with_context(client, [deadline: {30, :second}, metadata: %{"x-request-id" => id}], fn client ->
  {:ok, ns} = Temporal.Cloud.Namespaces.create(client, params)
  Temporal.Cloud.Service.await(client, ns.async_operation_id)
end)
```

The context applies to every call in the block, including the polling inside `await/3` — which is
the case that matters, since an unbounded `await` is the most likely way a Cloud call hangs a
caller.

**Cancellation** is a monitorable process, consistent with the mechanism chosen in
`activity-design.md` AC-1 rather than a second cancellation idiom:

```elixir
token = Temporal.Cloud.Client.cancellation_token(client)
# ... from elsewhere
Temporal.Cloud.Client.cancel(token)
```

In-flight RPCs return `{:error, :cancelled}` and `await/3` stops polling.

Deadline semantics: the scoped deadline is a ceiling, not an override. A per-call deadline shorter
than the scope's wins; longer is clamped. Anything else makes the scope's guarantee meaningless.

### Test plan

* Scoped deadline applies to every call in the block, including `await/3` polling.
* Per-call deadline shorter than the scope wins; longer is clamped.
* Metadata reaches every request in the block.
* Cancellation stops in-flight calls and halts `await/3`.
* Context does not leak outside the block, including when the block raises.

## CD-3 — Channel args and keepalive

### Current state

No surface for gRPC channel configuration. Cloud connections are long-lived control-plane
connections through NAT and load balancers, which is exactly the case where a missing keepalive
manifests as a connection that appears healthy and silently is not.

### Design

Expose on `connect/1`:

* `keepalive_time`, `keepalive_timeout`, `keepalive_permit_without_calls`
* `max_receive_message_length`, `max_send_message_length`
* `http2_max_pings_without_data`
* `channel_args` — an escape hatch passed through to the adapter for anything not surfaced

Defaults matching Temporal Cloud's documented recommendations: keepalive time 30s, timeout 15s,
permit-without-calls false. Explicit sensible defaults, not "whatever the gRPC library does" — the
latter is how a fleet ends up with silently half-open connections.

### Test plan

* Each option reaches the channel configuration.
* Defaults applied when unspecified.
* `channel_args` passes through unmodified.

## Plugin reuse

`Temporal.Client.Plugin` from `client-design.md` CL-5 applies here unchanged, including the in-tree
`ApiKey` plugin — Cloud API-key auth with refresh is the case that behaviour was designed around. Do
not define a `Temporal.Cloud.Plugin`.

## Test posture

Keep the mocked-unit-test posture, which is the right call for this app: TS's live-credential tests
are effectively skipped everywhere, so they verify nothing in practice.

Preserve the RPC-declaration regex scan against the generated stub — it is a cheap, high-value guard
against the resource layer drifting from the proto definitions, and it is the kind of test that keeps
paying off as the Cloud API grows.

The standing gap this does not close: no Cloud resource operation is verified against a live Cloud
account in either SDK's test tree. Closing it needs credentials in CI, which is an
infrastructure decision rather than a code one — recorded here, not designed.

## Dependencies

```
client-design.md (CL-1 RetryInterceptor)  ──> CD-1
client-design.md (CL-5 Plugin)            ──> ApiKey auth
activity-design.md (AC-1)                 ──> CD-2 (same cancellation-token idiom)
```

## Out of scope

* Changing the resource-module layer or `Service.await/3`, both of which are ahead of TS.
* Regenerating the Cloud protos.
