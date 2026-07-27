# Client — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/client`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Client" (5 gaps, 1 rated High) + top-gap #3
**Build order:** CL-1 is independent and should land early — it is the highest impact-to-effort item
in the whole parity effort. CL-5 depends on `data-conversion-design.md` DC-2.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| CL-1 | No default gRPC retry | High | No (behavior change: transient failures now retry) |
| CL-2 | No paginating `list` for Workflows/Activities | Medium | No |
| CL-3 | Async completion by-ID is Workflow-only | Medium | **Yes** (`*_by_id` argument shape) |
| CL-4 | `signal_with_start`, `start_update_with_start`, `describe` bypass interception | Medium | No |
| CL-5 | No Connection/Client plugin system | Medium | No |

## CL-1 — Default gRPC retry

### Current state

```elixir
# apps/temporal_client/lib/temporal/client/service.ex:19
def rpc(connection, service, rpc_name, request, options \\ []) do
  ...
  Interceptor.call(connection.interceptors, :client_rpc, input, fn input ->
    Telemetry.span([:client, :rpc], metadata(input), fn -> invoke(stub, input) end)
  end)
end
```

`invoke/2` (`:35`) calls the generated stub once and returns. There is no retry anywhere outside two
hand-written long-poll loops. Every client call in the SDK — start, signal, query, update, describe,
every Schedule and Deployment and Operator operation — is one transient network blip away from
surfacing an error to the caller. TS installs `makeGrpcRetryInterceptor` on every unary RPC by
default.

### Design

Add `Temporal.Client.RetryInterceptor`, installed by default in `Connection.connect/1` and
removable via `retry: false`.

**Retryable status codes**, matching `sdk-core`'s `is_retryable` classification:

| Code | Retry |
|---|---|
| `:unavailable`, `:resource_exhausted`, `:aborted`, `:internal`, `:unknown` | Yes |
| `:deadline_exceeded` | Yes, only if the *call* deadline has budget left |
| `:invalid_argument`, `:not_found`, `:already_exists`, `:permission_denied`, `:failed_precondition`, `:unauthenticated`, `:cancelled`, `:out_of_range`, `:unimplemented`, `:data_loss` | No |

`:already_exists` and `:failed_precondition` must not retry — they carry Workflow-level meaning
(`WorkflowExecutionAlreadyStarted`, Update rejection) that callers pattern-match on.

**Backoff**: exponential, `initial_interval: 20ms`, `multiplier: 2.0`, `max_interval: 5s`,
`max_attempts: 10`, full jitter. Same shape as TS.

**Idempotency.** Retrying a non-idempotent RPC can duplicate work. `StartWorkflowExecution` is safe
because it carries a `request_id`; the SDK must ensure a stable `request_id` is generated **once per
logical call, not once per attempt**. Audit every request-constructing call site for this — a
`request_id` regenerated inside the retry loop turns a retry into a duplicate start. This is the
single highest-risk detail in this workstream.

**Long polls are excluded.** The two existing long-poll loops manage their own lifecycle and
`deadline_exceeded` is their normal termination condition. The interceptor skips any RPC in a
`@long_poll` list (`poll_workflow_task_queue`, `poll_activity_task_queue`,
`poll_nexus_task_queue`, `get_workflow_execution_history` when `wait_new_event` is set).

Placement as an interceptor rather than inline in `invoke/2` means it composes with user
interceptors and with the OTel interceptor — and, critically, that a retry does not emit a second
`[:client, :rpc]` telemetry span. Install it **inside** the telemetry span so one logical call
remains one span, with `attempts` as a measurement.

### Public API

```elixir
Temporal.Client.Connection.connect(url, retry: false)
Temporal.Client.Connection.connect(url, retry: [max_attempts: 3, max_interval: {1, :second}])
```

### Test plan

* Each retryable code retries; each non-retryable code returns immediately.
* Backoff intervals grow as specified and respect `max_interval` (inject a clock).
* `max_attempts` exhaustion returns the last error, not a wrapper.
* `request_id` is identical across attempts of one logical start — assert on the captured requests.
* Long-poll RPCs are not retried.
* One telemetry span per logical call, with an `attempts` measurement > 1 on a retried call.
* `retry: false` restores single-shot behavior.

## CL-2 — Paginating list

### Current state

`Workflow.list/3` (`apps/temporal_client/lib/temporal/client/workflow.ex:399`) and
`Activity.list/3` (`activity.ex:56`) return one raw page and leave `next_page_token` to the caller.
`Schedule.stream/2` (`schedule.ex:93`) already implements exactly the right pattern with
`Stream.resource/3` — it simply was not applied to the two most-used list endpoints.

### Design

Add `Workflow.stream/3` and `Activity.stream/3` following `Schedule.stream/2` verbatim. Keep the
existing `list/3` returning a raw page — it is the documented escape hatch for manual pagination and
removing it would be a gratuitous break.

Add `Workflow.stream_histories/3`, the `intoHistories()` equivalent: streams executions and fetches
each one's history, for bulk replay testing. It composes `stream/3` with `fetch_history/2` and is
lazy, so a replay test over 10,000 executions does not materialize them.

Consistency note: three list surfaces (Schedules, Deployments) already use `stream`; using the same
name here keeps one vocabulary rather than introducing `list_all` or `each`.

### Test plan

* Multi-page stream yields every entry exactly once, in order.
* Single-page and empty results terminate cleanly.
* Laziness: taking 5 from a 3-page result issues one RPC (assert on the mock).
* `stream_histories/3` pairs each execution with its own history.

## CL-3 — Async completion by Activity ID

### Current state

`AsyncActivity.complete_by_id/5`, `fail_by_id/5`, `heartbeat_by_id/5`, and `cancel_by_id/5`
(`async_activity.ex:24`, `:48`, `:74`, `:100`) all take `workflow_id` as a required positional
argument. A Standalone Activity has no Workflow, so it can only be targeted by task token. TS makes
`workflowId` optional for exactly this reason.

### Design

Change the by-ID functions to take an options keyword instead of a positional `workflow_id`:

```elixir
AsyncActivity.complete_by_id(client, activity_id, result, workflow_id: "wf-1", run_id: "r-1")
AsyncActivity.complete_by_id(client, activity_id, result, [])   # Standalone Activity
```

Approved as a breaking change (pre-1.0) rather than adding a parallel `*_by_activity_id` family —
four more near-identical functions would make the module harder to use than the break costs.

### Test plan

* With and without `workflow_id`, for all four operations.
* Standalone-Activity targeting produces a request with an empty `workflow_id`.
* `run_id` is threaded when supplied.

## CL-4 — Interceptor coverage

### Current state

`signal_with_start`, `start_update_with_start`, and `describe` never route through
`Interception.call/4` (`interception.ex:33`). Cross-cutting concerns — tracing, auth, audit — cannot
hook them at the semantic layer. They still pass through `:client_rpc`, but that stage sees a raw
protobuf request, not the SDK-level arguments an interceptor wants to rewrite.

### Design

Route all three through `Interception.call/4` with operation atoms `:signal_with_start`,
`:start_update_with_start`, `:describe_workflow`. Mechanical; the pattern is established at every
other client operation.

`signal_with_start` is the notable one — without it, an OTel interceptor cannot inject trace context
into the start half of the operation, so the resulting Workflow starts a detached trace.

### Test plan

* Each stage is invoked with the expected input keys.
* An interceptor can rewrite headers on `signal_with_start` and the change reaches the request.
* Interceptors declaring only `[:client_rpc]` are unaffected.

## CL-5 — Connection and Client plugins

### Current state

No equivalent of TS's `ConnectionPlugin`/`ClientPlugin`. These exist in TS primarily to package
Cloud auth flows — API-key refresh, mTLS material, regional endpoint selection — as a single
installable unit rather than a checklist of connect options.

### Design

```elixir
defmodule Temporal.Client.Plugin do
  @callback init(config :: term()) :: {:ok, state :: term()} | {:error, term()}
  @callback connect_options(state :: term(), options :: keyword()) :: keyword()
  @callback interceptors(state :: term()) :: [module() | {module(), term()}]
  @optional_callbacks connect_options: 2, interceptors: 1
end
```

A plugin contributes connect options and interceptors; it is not a fourth interception layer. This
keeps the mechanism thin — the interception contract already exists and is well-shaped
(`Temporal.Common.Interceptor`), so a plugin is packaging, not new machinery.

Ship one in-tree implementation, `Temporal.Client.Plugin.ApiKey`, handling API-key auth with
refresh — the case TS's plugin system was built for and the one `temporal_cloud` users hit first.

The Cloud client gets the same treatment in `cloud-design.md` and reuses this behaviour rather than
defining its own.

### Test plan

* A plugin's `connect_options/2` reaches the channel configuration.
* A plugin's interceptors are installed and composed in declaration order.
* `ApiKey` plugin refreshes on expiry and retries the RPC once with the new credential.
* Plugin `init/1` returning `{:error, _}` fails `connect/1` with that reason.

## Dependencies

```
data-conversion-design.md (DC-2)
  └─> CL-5 / connection layer supplies namespace to the serialization context

CL-1 ──> cloud-design.md   (Cloud client reuses the retry interceptor)
CL-5 ──> cloud-design.md   (Cloud client reuses the plugin behaviour)
CL-4 ──> otel-design.md    (signal_with_start span needs the stage)
```

## Test posture

All 115 existing client tests are unit-level with every RPC mocked at the interceptor boundary. Two
of the workstreams here — CL-1 retry and CL-5 plugin auth — have failure modes that only appear
against a real server (actual status codes, actual credential rejection). These get integration
coverage as part of the work in `testing-design.md`, which changes integration tests from opt-in to
default-run.

Note the standing gap this does not close: none of this SDK's client-only features (Deployment
routing, Batch operations, Operator search-attributes and Nexus endpoints, pause/reset/delete) are
verified against a live server anywhere. That is tracked in `testing-design.md`, not here.

## Out of scope

* Replacing the `Temporal.Client.Service.rpc/5` generated-stub dispatch.
* A typed request builder per RPC.
