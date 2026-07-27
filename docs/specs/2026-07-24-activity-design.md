# Activity — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/activity`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Activity" (5 gaps, 1 rated High) + top-gap #7
**Build order:** After `data-conversion-design.md` (DC-2) and alongside `worker-design.md` (WK-5,
which supplies the `:worker_shutdown` reason).

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| AC-1 | Cancellation is poll-only, not push-based | High | No |
| AC-2 | No Activity-scoped log or metrics | Medium | No |
| AC-3 | No structured cancellation-reason API | Medium | **Yes** (`cancellation_requested?/0` semantics preserved, reason moves out of the message string) |
| AC-4 | Thin `Info` / `Context` surface | Medium | No |
| AC-5 | No Activity-scoped client accessor or DI convention | Medium | No |

## AC-1 — Push-based cancellation

### Current state

Cancellation arrives as a message to the Activity process — `{:temporal_activity_cancel, reason}` —
and is only observed at three points where the code happens to check the mailbox:
`Context.heartbeat/1`, `Context.sleep/1` (`context.ex:95`), and `cancellation_requested?/0` (`:64`),
via `receive` blocks at `context.ex:191` and `:244`.

An Activity blocked in `:gen_tcp.recv/2`, an HTTP client call, or a database query never reaches
those points. It runs to its timeout no matter how promptly the server requested cancellation. TS
hands Activity code a real `AbortSignal` that can be passed directly into `fetch` or any
abort-aware library.

### Design

BEAM has no `AbortSignal`, but it has something strictly more general: monitorable processes. Build
the push mechanism on that rather than emulating a callback object.

**Three layers, each useful on its own.**

**1. A cancellation token process.** `Context.cancellation_token/0` returns a pid that stays alive
for the Activity's lifetime and exits with reason `{:temporal_cancelled, reason}` the moment
cancellation arrives. Any code that can monitor a process can now react to cancellation:

```elixir
token = Context.cancellation_token()
ref = Process.monitor(token)
receive do
  {:DOWN, ^ref, :process, _, {:temporal_cancelled, reason}} -> cleanup(reason)
  {:http_response, body} -> body
end
```

This is the primitive. It composes with `receive`, with `Task.await/2` alternatives, and with any
OTP-shaped library, without the SDK needing to know anything about the caller's I/O.

**2. A cancellation callback.** `Context.on_cancel(fun)` runs `fun` in a separate process when
cancellation arrives. This is the direct `AbortSignal` analogue — the registered function closes the
socket, cancels the query, or kills the connection that the blocked Activity is waiting on:

```elixir
{:ok, conn} = MyHttp.connect(url)
Context.on_cancel(fn -> MyHttp.close(conn) end)
MyHttp.await_response(conn)   # unblocks because the socket was closed
```

Running it off the Activity process is essential — the Activity process is blocked, which is the
entire problem.

**3. A supervised wrapper.** `Context.with_cancellation(fun)` runs `fun` in a monitored task and
returns `{:ok, result}` or `{:error, {:cancelled, reason}}`, killing the task on cancellation. The
convenience form for code that has no cleanup handle and just needs to stop.

`cancellation_requested?/0`, `heartbeat/1`, and `sleep/1` keep working exactly as they do now — the
cooperative path stays for Activities that are already structured around it. This is additive.

The genuine BEAM advantage the comparison identifies — forced cancellation via `Process.exit(:kill)`
that Node cannot match — is preserved and unaffected.

### Test plan

* Token process exits with the correct reason on cancellation and stays alive otherwise.
* Token process is cleaned up when the Activity completes normally (no leak).
* `on_cancel/1` callback runs off the Activity process, and runs even when the Activity is blocked.
* Multiple `on_cancel/1` registrations all run; one raising does not prevent the others.
* `with_cancellation/1` returns the result normally and `{:error, {:cancelled, _}}` on cancel.
* Cooperative path (`heartbeat`, `sleep`, `cancellation_requested?`) is unchanged.

## AC-2 — Activity-scoped logging and metrics

### Current state

The `Context` struct (`context.ex:11-30`) has no logging or metrics field. Every TS Activity gets
auto-tagged structured logs and metrics for free; Elixir Activities get nothing built in.

### Design

`Temporal.Activity.Logger` and `Temporal.Activity.Metrics`, auto-tagging every entry with
`activity_id`, `activity_type`, `workflow_id`, `run_id`, `attempt`, `task_queue`, and `namespace`
from the current context.

No replay suppression — unlike Workflow code, Activities run exactly once, which is why the
Workflow-side equivalent in `workflow-design.md` (WF-3) needs suppression and this does not. The two
modules deliberately do not share an implementation for that reason.

Metrics emit through `Temporal.Common.Telemetry`, so existing telemetry handlers pick them up
without new wiring.

### Test plan

* Tags present and correct on both surfaces.
* Calling outside an Activity raises the standard "outside an Activity execution" error rather than
  emitting untagged.
* Metrics reach a `:telemetry` handler.

## AC-3 — Structured cancellation reasons

### Current state

`cancellation_requested?/0` returns a bare boolean. The reason exists — it is carried in the
`{:temporal_activity_cancel, reason}` message and reaches `context.ex:196` and `:245` — but it is
then folded into a raised exception's message string (`:298`) rather than exposed as a queryable
field. TS exposes six typed variants.

### Design

`Context.cancellation_details/0` returning `nil` or:

```elixir
%Temporal.Activity.CancellationDetails{
  reason: :cancel_requested | :not_found | :timed_out | :worker_shutdown | :paused | :reset,
  message: String.t() | nil
}
```

The six reasons match TS's taxonomy exactly, so cross-SDK documentation and user expectations
transfer. Populate from:

| Reason | Source |
|---|---|
| `:cancel_requested` | `cancel_requested` on a heartbeat response (`context.ex:150`) |
| `:not_found` | `NotFound` error from a heartbeat RPC |
| `:timed_out` | heartbeat-timeout detection in the heartbeat manager |
| `:worker_shutdown` | `worker.ex:115` shutdown message — see `worker-design.md` WK-5 |
| `:paused` | `activity_paused?` already tracked on the context struct |
| `:reset` | reset detection on the heartbeat response |

`CancelledError` keeps its message but gains a `details` field carrying the same struct, so code that
rescues rather than polls also gets the typed reason.

### Compatibility

`cancellation_requested?/0` is unchanged. The break is only for code parsing the reason out of an
exception message string — which was never a supported interface.

### Test plan

* One test per reason, asserting the correct variant reaches `cancellation_details/0`.
* `CancelledError.details` carries the same struct.
* `nil` before any cancellation.

## AC-4 — Info and Context completeness

### Current state

Missing retry policy, priority, schedule-to-close timeout, heartbeat-timeout value, `is_local`, and
a public task-token accessor. `Executor.context/4` does not populate retry policy or priority from
the task even though the task carries them.

### Design

Add to the struct and populate from `PollActivityTaskQueueResponse`:

`retry_policy`, `priority`, `schedule_to_close_timeout`, `start_to_close_timeout`,
`heartbeat_timeout`, `current_attempt_scheduled_time`, `is_local`, and `task_token` (public
accessor — needed for async completion from inside an Activity, which is currently impossible
without reaching into the struct).

`is_local` is the one with behavioral weight: Local Activities have no server-side heartbeating, and
Activity code that heartbeats should be able to detect that its heartbeats are no-ops rather than
silently assuming they are recorded.

### Test plan

* Each field populated from a fixture task.
* `is_local` true under `Temporal.Workflow.start_local_activity/3` and false under a normal
  Activity.
* Absent fields default to `nil`, not to a fabricated value.

## AC-5 — Activity-scoped client and dependency injection

### Current state

No `Context.current().client` equivalent for calling back to the server from inside an Activity, and
no documented dependency-injection pattern. The connection is on the context struct
(`@enforce_keys [:connection, ...]`) but there is no supported way to get a client from it.

### Design

**Client accessor.** `Context.client/0` returns a `Temporal.Client` built from the Activity's own
connection — the common cases being an Activity that starts a child Workflow, signals another
Workflow, or lists executions. Reuses the connection rather than opening a new one, so it inherits
the retry interceptor from `client-design.md` CL-1 and the configured codecs.

**Dependency injection.** TS's convention is closure-based Activity definitions. Elixir has a more
natural equivalent that should be documented rather than invented: register Activities as
`{module, opts}` and pass `opts` to the Activity function, so dependencies are supplied at Worker
construction:

```elixir
Temporal.Worker.start_link(
  activities: [{MyActivities, [repo: MyApp.Repo, http: MyApp.HttpClient]}]
)
```

This is primarily a documentation gap — the registration path already accepts a tuple. The work is
to make `opts` reach the Activity function reliably, document the pattern, and test it.

### Test plan

* `Context.client/0` reuses the connection and inherits interceptors.
* An Activity signals another Workflow through it end to end.
* Registered options reach the Activity function.
* Calling `client/0` outside an Activity raises.

## Test posture

Existing coverage is 3 files / 19 tests, and `Temporal.Activity.Executor` — the module that actually
runs the Activity function — **has no test file in `temporal_activity/test` at all**. It is only
exercised indirectly from another app's suite.

Creating `executor_test.exs` is a prerequisite for this work, not a nice-to-have: AC-1, AC-3, and
AC-4 all change the executor's context construction and cancellation delivery, and none of it can be
verified safely without direct coverage. Do this first.

## Dependencies

```
data-conversion-design.md (DC-2)
  └─> AC-4 (Activity fields feed the serialization context)

worker-design.md (WK-5)
  └─> AC-3 (:worker_shutdown reason)

client-design.md (CL-1)
  └─> AC-5 (Context.client/0 inherits the retry interceptor)

workflow-design.md (WF-1)
  └─> AC-1 (scope cancellation is what delivers Activity cancellation)
```

## Out of scope

* Replacing the per-Activity process model.
* Changing the heartbeat manager's throttling or backoff.
