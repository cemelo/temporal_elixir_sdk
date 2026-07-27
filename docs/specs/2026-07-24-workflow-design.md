# Workflow — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/workflow` + `sdk-core` state-machine semantics
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Workflow" (7 gaps, 2 rated High) + top-gap #1, #2, #10
**Build order:** After `data-conversion-design.md`. WF-1 is the largest single piece of work in the
whole parity effort and should be its own implementation plan.

## Execution model this design builds on

Worth stating explicitly, because every decision below depends on it and it differs from both TS
and the Erlang SDK.

`Temporal.Workflow.Runtime.run/4` (`apps/temporal_workflow/lib/temporal/workflow/runtime.ex:73`)
executes Workflow code **top-to-bottom in a single BEAM process on every Workflow Task**. There is
no coroutine and no continuation. When the code reaches an operation whose result is not yet in
history, `block/1` (`:1332`) throws `{:temporal_blocked, reason}`, the whole invocation unwinds, and
the accumulated commands are flushed. The next task re-runs the function from the beginning, and
`consume_signature/2` (`:1096`) matches each re-issued command against history instead of
re-issuing it.

Consequences that shape this spec:

* **State lives in the process dictionary** under `{Runtime, :state}`, discarded after each task.
  Anything that must survive a task boundary belongs in history, not in a struct field.
* **Any structure built during execution is rebuilt identically each task**, provided the code is
  deterministic. A scope registry is therefore free — it does not need persisting.
* **"Cancel this future" is always "emit a cancellation command in the right position"**, never
  "interrupt a running computation." There is nothing to interrupt.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| WF-1 | Cancellation scopes cancel nothing | High | **Yes** (`cancel/1` stops being a no-op) |
| WF-2 | Local Activities run sequentially | Medium | No |
| WF-3 | No Workflow-scoped logging / metrics / sinks | Medium | No |
| WF-4 | No `all_handlers_finished` / unfinished-handler policy | Medium | No |
| WF-5 | Outbound interceptors miss timer, local Activity, Nexus | Medium | No |
| WF-6 | Thin `WorkflowInfo` / `Context` | Medium | No |
| WF-7 | Determinism diagnostics and safe-equivalent documentation | High→Low | No |

## WF-1 — Cancellation scopes that actually cancel

### Current state

The entire implementation is 24 lines
(`apps/temporal_workflow/lib/temporal/workflow/cancellation_scope.ex`). `run/2` pushes the scope
onto `state.cancellation_scope_stack` (`runtime.ex:237`); `cancel/1` puts the scope id into
`state.cancelled_scopes` (`:250`); `cancellation_requested?/0` reads the top of the stack (`:217`).

Nothing else reads `cancelled_scopes`. No Activity, timer, child Workflow, or Nexus operation
started inside a scope is associated with it. `CancellationScope.cancel/1` returns `:ok` and has no
observable effect on any pending operation. The two central Temporal idioms — cancel a sub-tree,
race a timeout against work — have no working implementation.

### Design

**Scope identity and nesting.** Extend the scope struct with its ancestry, resolved at push time:

```elixir
defstruct [:id, :parent_id, cancellable?: true]
```

`run_cancellation_scope/2` sets `parent_id` from the current stack top. A scope is *effectively
cancelled* when it or any ancestor is in `cancelled_scopes`, stopping at the first
`cancellable?: false` scope — a non-cancellable scope is a firewall in both directions, exactly as
TS's `CancellationScope.nonCancellable` behaves.

**Registration.** Add `scope_members: %{scope_id => [operation_key]}` and
`operation_scope: %{operation_key => scope_id}` to `Runtime.State`. Every command-issuing entry
point — `start_activity/3`, `start_timer/2`, `start_child/3`, `start_nexus/5`,
`start_local_activity/3`, `signal_external/4` — registers its operation key against the current
stack top before returning its `Future`. Operations started outside any scope register against a
synthetic root scope id, which is what root Workflow cancellation already keys off
(`root_cancellation_requested?/1`, `:232`).

Both maps are rebuilt identically on every replay because registration happens on the deterministic
code path. Neither is persisted.

**Cancellation.** `cancel_scope/1` becomes:

1. Add the scope id to `cancelled_scopes` (as today).
2. Walk `scope_members` for that scope and every descendant scope.
3. For each member operation still pending, route through the existing
   `should_issue_cancellation?/3` → `issue_cancellation/3` path (`:1192`, `:1197`). Reusing that
   path is what makes this replay-safe: it already distinguishes "issue a new cancellation command"
   from "this cancellation is already in history," and already tracks `issued_cancellations` so a
   re-executed `cancel/1` does not emit a duplicate command.

Operations already resolved or already cancelled are skipped. Cancelling a scope twice is a no-op
on the second call.

**Await semantics.** `await/1` on a future whose operation is in an effectively-cancelled scope
raises `Temporal.Failure.CancelledError` once the server confirms the cancellation, matching the
existing per-future cancellation path. It does **not** raise immediately on `cancel_scope/1` —
cancellation in Temporal is a request, and the operation may still complete successfully. This
matches TS and is the behavior that makes saga compensation correct.

**Timeout composition.** Add:

```elixir
Temporal.Workflow.cancellation_scope([timeout: {30, :second}], fn ->
  Workflow.execute_activity(SlowThing, [arg])
end)
```

Implemented as: start a timer, run the body, and if the timer fires first, cancel the scope. Because
the body blocks and unwinds, "fires first" is evaluated as: on re-execution, if the timer's fired
event is in history and the body's operation is not resolved, cancel. Returns
`{:ok, result} | {:error, :timeout}`. This is the `withTimeout` equivalent the comparison notes is
missing, and it is the single most-requested shape in practice.

**Root propagation.** Workflow cancellation currently only surfaces through
`cancellation_requested?/0`. With a scope registry present, root cancellation also cancels every
pending operation in a cancellable scope, which is what TS does and what users expect from
`workflow.cancel()`.

### Public API

```elixir
# behavior change — previously a silent no-op
CancellationScope.cancel(scope)

# new
Workflow.cancellation_scope([timeout: duration], fun)   # -> {:ok, term} | {:error, :timeout}
CancellationScope.cancelled?(scope)                     # effective, walks ancestry
```

### Compatibility

**Breaking by design.** Code that calls `cancel/1` today gets a no-op and may depend on that
accidentally. There is no deprecation path that makes sense — the function's documented purpose is
to cancel, and it does not. Call it out prominently in the changelog.

### Test plan

The comparison notes TS dedicates a whole file plus 12 fixture workflows to this area; this SDK has
none. Minimum set:

* Cancelling a scope emits cancellation commands for one, several, and zero pending operations.
* Nested scopes: cancelling a parent cancels descendants' operations.
* `non_cancellable` blocks propagation from an ancestor and from root cancellation.
* Cancellation is idempotent across re-execution — a re-run task emits no duplicate command
  (assert on the emitted command list, which is the property replay correctness actually depends on).
* Replay a history containing scope cancellation and assert no `DeterminismError`.
* `timeout:` composition — body wins, timer wins, and body wins on the replay of a timer-won run.
* Root Workflow cancellation cancels in-scope operations but not `non_cancellable` ones.
* Awaiting a cancelled-but-completed operation returns the result rather than raising.

## WF-2 — Concurrent Local Activities

### Current state

`start_local_activity/3` (`runtime.ex:509`) calls `execute_local_activity_now/6` (`:537`)
synchronously, appends the marker, and returns an already-resolved `Future`. The module's own doc
comment concedes: two Local Activities run in sequence, not in parallel. `LocalActivity.run/2`
already spawns a monitored process per attempt (`local_activity.ex:172`), so the isolation exists —
only the scheduling is serialized.

### Design

Split start from collection while preserving command order.

1. `start_local_activity/3` reserves its marker's position in the command stream immediately —
   appending a placeholder that carries the operation id — spawns the attempt via the existing
   `LocalActivity.run/2` machinery, records `{id, pid, monitor}` in
   `state.pending_local_activities`, and returns an **unresolved** `Future`.
2. Resolution happens at the first of: `await/1` on that future, or the end of Workflow code
   execution before commands are flushed. Both drain `pending_local_activities`, wait on the
   monitors, and patch each placeholder with the real marker.
3. Replay is unchanged: a marker present in history is consumed by `consume_signature/2` and no
   process is spawned.

Reserving the slot at start time is what keeps this deterministic — command order follows the order
`start_local_activity/3` was *called*, never the order attempts happen to finish. Two runs with
different completion timings produce byte-identical command streams.

Schedule-to-close deadlines are enforced per attempt as today; the deadline clock starts at spawn,
not at collection.

**`LocalActivityDoBackoff` equivalent.** When a Local Activity's retry backoff would push it past
the Workflow Task timeout, `sdk-core` does not sleep inside the task — it emits a timer and retries
in a later task. Implement the same: if the next attempt's backoff exceeds the remaining task
budget, append a timer command, record the attempt count in the marker, and resume the retry
sequence on the next task. Without this, a Local Activity with a long retry policy stalls the whole
Workflow Task until the server times it out.

### Test plan

* Two Local Activities started before either is awaited run concurrently (assert on wall-clock
  overlap via instrumented hooks, not on timing alone).
* Command order matches call order regardless of completion order — run with deliberately inverted
  durations.
* Replay of a concurrent-fan-out history produces no `DeterminismError`.
* Backoff exceeding the task budget emits a timer and resumes on the next task.
* An attempt that raises still resolves its future and records a failure marker.
* Existing process-per-attempt isolation and hard-kill-on-timeout behavior is preserved.

## WF-3 — Workflow-scoped logging, metrics, and sinks

### Current state

No replay-aware logging. A raw `Logger` call in Workflow code re-emits on every replay, so a
Workflow with a long history floods logs with duplicates of lines that were already written. There
is no metrics emission path from Workflow code at all.

### Design

**`Temporal.Workflow.Logger`** — a thin wrapper that (a) suppresses emission while
`info().replaying?` is true, and (b) auto-tags every entry with `workflow_id`, `run_id`,
`workflow_type`, `task_queue`, and `attempt` from the context. Suppression, not deduplication:
matching what OTel already does for spans in this SDK
(`open_telemetry.ex` "Replay safety") keeps one consistent rule across observability surfaces.

**`Temporal.Workflow.Metrics`** — `counter/3`, `gauge/3`, `histogram/3`, emitting through
`Temporal.Common.Telemetry` with the same auto-tags and the same replay suppression.

**Sinks** — TS's `proxySinks` exists because a V8 isolate cannot reach the host process. On BEAM
there is no such barrier: Workflow code can call any module directly. Implement the *replay-safe
one-shot* property, which is the part that actually matters, as
`Temporal.Workflow.sink(fun)` — runs `fun` exactly once, never on replay, result not recorded in
history and therefore not available to Workflow code. That is deliberately weaker than
`side_effect/1` (which does record) and is the correct primitive for fire-and-forget external
effects like emitting a log line to a third-party collector.

Do not port the `proxySinks` naming or its interface-registration ceremony; it is an artifact of the
isolate boundary.

### Test plan

* Log and metric calls emit on first execution and are silent during replay.
* Auto-tags present and correct.
* `sink/1` runs once across a replayed history.
* No history growth from any of the three (assert command list is unchanged).

## WF-4 — Unfinished handler policy

### Current state

No bookkeeping of in-progress Signal or Update handlers. A Workflow can complete or continue-as-new
while a handler is mid-flight; the handler's work is silently lost and, for Updates, the caller
waits until it times out. TS guards this explicitly because it is a known Temporal footgun.

### Design

Track in-flight handlers in `State` as handlers start and finish. Add:

* `Temporal.Workflow.all_handlers_finished?/0` — for use in a `condition/1` before completing.
* A per-handler `:unfinished_policy` option on `set_signal_handler/2` and `set_update_handler/3`,
  values `:warn_and_abandon` (default, matches TS) and `:abandon`.
* On Workflow completion or continue-as-new with handlers still in flight, emit a warning naming
  each unfinished handler — through `Temporal.Workflow.Logger` so it is replay-suppressed.

The documented idiom becomes:

```elixir
Workflow.condition(&Workflow.all_handlers_finished?/0)
```

### Test plan

* Completing with an in-flight handler warns and names it.
* `:abandon` suppresses the warning.
* `all_handlers_finished?/0` gates completion correctly under `condition/1`.
* Continue-as-new path warns identically.

## WF-5 — Outbound interceptor coverage

### Current state

`outbound/2` (`runtime.ex:573`) is applied to Activity, child Workflow, and external-Signal
operations. `start_timer/2`, `start_local_activity/3`, and `start_nexus/5` bypass it, so an
interceptor cannot see or rewrite them — most importantly cannot inject headers, which is how trace
context propagates.

### Design

Route all three through `outbound/2` with new operation atoms `:start_timer`,
`:start_local_activity`, `:start_nexus_operation`. No structural change; the pattern is already
established at the three existing call sites.

Because `Temporal.Common.Interceptor` defaults an interceptor with no `operations/0` callback to
`[:client_rpc]` only (`interceptor.ex` `handles?/2`), adding stages cannot break an existing
interceptor. That property is why this is a non-breaking change and is worth preserving.

`open_telemetry.ex` gains `:start_nexus_operation` in its `@outbound` list as part of
`otel-design.md`.

### Test plan

* Each new stage is invoked, receives the expected input shape, and can rewrite headers.
* An interceptor declaring only `[:client_rpc]` is unaffected by the new stages.

## WF-6 — WorkflowInfo / Context completeness

### Current state

`Temporal.Workflow.Context` is missing execution/run/task timeouts, priority, root-Workflow info,
and Worker-deployment-version fields. There is also no read-only escape hatch for nondeterministic
randomness in query and validator contexts, which TS exposes as `workflow.unsafe`.

### Design

Add to the context struct, populated from `WorkflowExecutionStartedEventAttributes` during
`Index.build/2`:

`workflow_execution_timeout`, `workflow_run_timeout`, `workflow_task_timeout`, `priority`,
`root_workflow_execution` (`workflow_id`/`run_id`), `parent_workflow_execution`,
`worker_deployment_version`, `cron_schedule`, `retry_policy`, `attempt`.

Add `Temporal.Workflow.Unsafe.random/0` and `Unsafe.now/0` — genuinely nondeterministic, permitted
only in query handlers and Update validators, raising in the main Workflow path. The main path
already has deterministic `now/0`, `uuid4/0`, and `random/0` and those remain the only sanctioned
choices there.

### Test plan

* Each field populated from a fixture history.
* Fields absent from history default to `nil`, not to a fabricated value.
* `Unsafe.*` raises on the main path and works inside a query handler.

## WF-7 — Determinism: diagnostics and documentation

### Scope decision

**A Workflow sandbox is explicitly out of scope**, on the evidence that no official SDK this project
targets ships one on a comparable runtime. The .NET SDK's own README states: *"Developers must be
vigilant as .NET lacks a sandbox to prevent non-deterministic calls"* — and it ships an
`.editorconfig` telling users to *disable* the analyzer rules that fire on Workflow code. Go ships
static analysis as a separate binary, not in the SDK. TS's V8 isolate is available to TS because JS
has cheap isolates; BEAM has no equivalent primitive.

What this SDK is missing is therefore not enforcement but **diagnostics and a documented safe
surface**. Two deferred options are recorded at the end of this section rather than designed.

### Design

**Richer `DeterminismError`.** Today the error reports a mismatch. Adopt the Erlang SDK's payload
shape, which is the most informative of any SDK reviewed — it reports `actual_awaitable`,
`actual_event`, `expected_awaitable`, `expected_command`. Extend
`Temporal.Failure.DeterminismError` with:

* `expected` — the command signature replay expected at this position.
* `actual` — the signature the code produced.
* `history_event_id` and `command_index` — where in the stream the divergence occurred.
* `hint` — a rule-based suggestion for the common shapes (signature kind changed → "code path
  differs"; same kind, different id → "operation id is not deterministic"; extra command → "new
  code before existing operations, consider `patched?/1`").

`Temporal.Worker.Replayer` already does field-by-field terminal-command diffing and is described in
the comparison as richer than TS's equivalent. This puts the same quality of diagnosis on the
production path, not just the replay-testing path.

**Do not add a pluggable strictness knob.** The Erlang SDK offers `_temporal` and `_strict` check
modules. This SDK's `CommandSignature` already matches `sdk-core` exactly and documents at length
why option fields must not be compared (`command_signature.ex:6-36`). A strict mode would let users
opt into false nondeterminism — a Workflow Task that fails the check fails forever. Correcting the
comparison document: its claim that this SDK flags "option-level changes like retry policy or
headers" is wrong; `CommandSignature` deliberately excludes those and is right to.

**Document the safe surface.** A `docs/determinism.md` guide listing, for each nondeterminism
source, the sanctioned replacement:

| Instead of | Use |
|---|---|
| `DateTime.utc_now/0`, `System.os_time/0` | `Workflow.now/0` |
| `:rand.*`, `Enum.random/1` | `Workflow.random/0`, `random/1` |
| `UUID` generation | `Workflow.uuid4/0` |
| `Application.get_env/2` | `Workflow.side_effect/1` wrapping the read |
| `System.get_env/1` | `Workflow.side_effect/1` wrapping the read |
| File / network / database I/O | an Activity |
| `spawn`, `Task.async`, `receive` | `start_activity/3`, `condition/1` |

The two config-read rows are the Erlang SDK's `record_app_env/1` and `record_os_env/1` insight:
application and OS environment are read-once-per-deploy values that silently change between the
original execution and a replay months later. `side_effect/1` already provides the recording
primitive; this is a documentation gap, not a missing feature.

**Seed `:rand` in the Workflow process.** `random_state/0` (`runtime.ex:364`) already derives an
`:exsss` seed from the run ID but keeps it in the `State` struct, so a direct `:rand.uniform/0` or
`Enum.random/1` bypasses it. Also call `:rand.seed/2` on the Workflow process at task start with
the same derivation. Three lines, no hot-path cost, no new API, and it converts a class of
production-time `DeterminismError` into correct behavior. This is not enforcement — it is making the
default path safe, the same reason TS replaces `Math.random` inside its isolate.

### Deferred, not designed

* **Compile-time checker** (Mix compiler tracer flagging banned calls in `use Temporal.Workflow`
  modules). Closest to Go's `workflowcheck` and TS's ESLint plugin. Deferred because no SDK ships
  one in-process and it carries ongoing false-positive triage.
* **Runtime guard** (`:erlang.trace/3` on the Workflow process raising on spawn/port/receive).
  The .NET SDK has the nearest precedent — a tracing event listener that throws
  `InvalidWorkflowOperationException` when Workflow code schedules onto a non-deterministic
  scheduler, disableable via `DisableWorkflowTracingEventListener`. Worth revisiting if replay
  failures in the field turn out to cluster on accidental process/IO use.

### Test plan

* `DeterminismError` carries expected/actual/position for each divergence class.
* Each `hint` rule fires on its intended shape.
* `:rand.uniform/0` called directly from Workflow code returns the same sequence across replays.
* `Enum.random/1` likewise.
* Determinism guide examples compile and behave as documented (doctest where practical).

## Dependencies

```
data-conversion-design.md (DC-2)
  └─> WF-3 (metrics tags carry namespace from the serialization context)

WF-1 ──> WF-2  (concurrent Local Activities register in scopes)
WF-5 ──> otel-design.md (Nexus outbound span needs the stage to exist)
WF-1 ──> activity-design.md (scope cancellation drives Activity cancellation delivery)
```

## Out of scope

* A Workflow sandbox (see WF-7).
* Pluggable determinism-check strictness.
* Replacing the re-execution model with continuations.
