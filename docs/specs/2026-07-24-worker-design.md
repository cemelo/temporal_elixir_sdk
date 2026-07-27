# Worker — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `packages/worker` + `sdk-core` tuner/versioning semantics
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Worker" (5 gaps, 2 rated High) + top-gap #5
**Build order:** Independent of the other specs. WK-2 should come first — it is the only gap with
*zero* test coverage today, which makes it the riskiest surface in the SDK.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| WK-1 | No resource-based or custom slot supplier | High | No |
| WK-2 | Worker Deployment/Versioning is an untyped, untested passthrough | High | **Yes** (validation rejects malformed input) |
| WK-3 | No poller autoscaling | Medium | No |
| WK-4 | No Worker-level interceptor or plugin surface | Medium | No |
| WK-5 | Single shared shutdown timeout | Medium | No (keyword form is additive; integer timeout still works) |

## What not to break

The comparison identifies three Elixir-only strengths in this app that this work must preserve:

* A real OTP supervision tree — pollers, slot suppliers, rate limiters, and the Workflow cache are
  independently supervised with restart policies (`worker/supervisor.ex`), versus TS's single-process
  event loop.
* `SlotSupplier` monitors queued waiters, so a poller killed mid-wait can never permanently strand a
  concurrency slot (`slot_supplier.ex:62`).
* Forced cancellation via `Process.exit(:kill)` on shutdown — Node cannot forcibly interrupt a hung
  Promise chain.

Every design below is additive to that structure, not a replacement for it.

## WK-1 — Pluggable and resource-based slot suppliers

### Current state

`Temporal.Worker.SlotSupplier` is a fixed-size counting semaphore: `acquire/1`, `try_acquire/1`,
`release/1`, `status/1`, backed by an integer `available` and a queue of monitored waiters. Size is
set at supervisor init and never changes. There is no CPU or memory target, no autoscaling, and no
way for a user to supply backpressure logic.

### Design

**Extract a behaviour** rather than adding modes to the existing GenServer:

```elixir
defmodule Temporal.Worker.SlotSupplier do
  @callback init(options :: keyword()) :: {:ok, state}
  @callback try_reserve(state, slot_info) :: {:ok, permit, state} | {:full, state}
  @callback release(state, permit, outcome) :: state
  @callback status(state) :: map()
end
```

`slot_info` carries `{:workflow | :activity | :local_activity | :nexus, task_queue, sticky?}` so a
supplier can make per-task-type decisions. `outcome` is `:completed | :failed | :timed_out`, which
resource-based tuning needs to distinguish a slot freed normally from one freed by a crash.

Three implementations:

* **`SlotSupplier.Fixed`** — today's counting semaphore, extracted unchanged. Remains the default.
  The waiter-monitoring behavior moves with it intact.
* **`SlotSupplier.ResourceBased`** — targets CPU and memory utilization, matching `sdk-core`'s
  `ResourceBasedTuner`. Options: `target_memory_usage` (default 0.8), `target_cpu_usage`
  (default 0.9), `min_slots`, `max_slots`, `ramp_throttle`. Reads BEAM-native sources —
  `:memsup.get_system_memory_data/0` and `:cpu_sup.util/0` from `:os_mon` — rather than shelling
  out. `:os_mon` becomes an optional dependency; the module raises a clear error at init if it is
  not started, rather than silently degrading to fixed sizing.
* **`SlotSupplier.Custom`** — the user's own module, for queue-depth or downstream-health
  backpressure.

The GenServer becomes a thin holder that delegates to the behaviour, so supervision and waiter
monitoring stay in one place and implementations stay pure.

**Tuner configuration**, matching `sdk-core`'s shape so per-task-type tuning is expressible:

```elixir
Temporal.Worker.start_link(
  tuner: [
    workflow: {SlotSupplier.Fixed, max: 100},
    activity: {SlotSupplier.ResourceBased, target_cpu_usage: 0.8, max_slots: 500},
    local_activity: {SlotSupplier.Fixed, max: 50}
  ]
)
```

Existing `max_concurrent_*` options keep working and are translated to `Fixed` internally.

### Test plan

* `Fixed` passes the existing slot-supplier suite unchanged, including the stranded-slot regression.
* `ResourceBased` grows toward `max_slots` under low utilization and shrinks under high, with
  injected resource readings (never real system load — that would be a flaky test).
* `min_slots` is never violated, including at startup.
* `Custom` supplier is invoked for reserve and release with correct `slot_info` and `outcome`.
* Missing `:os_mon` raises at init with an actionable message.
* Per-task-type tuner config routes each task type to its own supplier.

## WK-2 — Typed Worker Deployment / Versioning

### Current state

`:deployment_options` and `:versioning_behavior` are raw keyword lists threaded to RPC calls with no
validation, no defaults, and no typing. **No worker test touches this path at all** — contrast TS's
11+2+2 dedicated tests. This is the largest untested surface in the SDK, and it governs which
Workflow code version the server routes traffic to; a malformed value is a production routing fault.

The client-side Deployment API is comparatively strong — a full Worker Deployment/Versioning v2
client that TS's client package lacks entirely. The gap is entirely on the Worker side.

### Design

Replace the raw keyword list with a validated struct:

```elixir
defmodule Temporal.Worker.DeploymentOptions do
  defstruct [:deployment_name, :build_id, use_worker_versioning: false,
             default_versioning_behavior: :unspecified]
end
```

Validation at Worker start, failing fast rather than at first poll:

* `use_worker_versioning: true` requires both `deployment_name` and `build_id` — a versioned Worker
  with no version is the failure mode that silently routes traffic wrong.
* `deployment_name` and `build_id` must be non-empty and must not contain the deployment-name
  separator the server reserves.
* `default_versioning_behavior` ∈ `:unspecified | :pinned | :auto_upgrade`.
* `:pinned` or `:auto_upgrade` without `use_worker_versioning: true` is an error, not a silent no-op.

**Per-Workflow versioning behavior** via the `use Temporal.Workflow` macro:

```elixir
use Temporal.Workflow, versioning_behavior: :pinned
```

which the Worker reads when completing a Workflow Task. A Workflow with no declared behavior falls
back to `default_versioning_behavior`; if that is `:unspecified` and versioning is on, the Worker
raises at registration — matching `sdk-core`, which treats an undeclared behavior under versioning
as a configuration error rather than a default.

### Compatibility

Breaking for anyone passing malformed options today. Given zero test coverage and the routing
consequences, failing loudly is the point.

### Test plan

This is where the bulk of new Worker test effort goes — the target is TS's 15 tests, not a token
few:

* Each validation rule, positive and negative.
* Deployment options reach `RespondWorkflowTaskCompleted` and the poll request correctly.
* Per-Workflow `versioning_behavior` overrides the default; undeclared + `:unspecified` raises.
* Sticky-queue interaction: a versioned Worker's sticky attributes carry the deployment version.
* Integration: two Workers on different build IDs, current-version routing sends tasks to the right
  one. Requires a live server — covered by the default-run integration change in
  `testing-design.md`.

## WK-3 — Poller autoscaling

### Current state

Poller counts are static integers fixed at supervisor init
(`worker/supervisor.ex:100`, `:131`). There is no server-feedback-driven scaling.

### Design

Server poll responses carry `poller_scaling_decision`, a signed delta the server uses to tell the
Worker to add or remove pollers. Honor it:

* Add `Temporal.Worker.PollerScaler`, a supervised GenServer per Worker and task type, that reads
  scaling decisions from poll results and starts or stops `Poller` children within
  `[min_pollers, max_pollers]`.
* Scale-up is immediate; scale-down is throttled (default 30s minimum between removals) so a brief
  lull does not tear down capacity that is about to be needed.
* A poller being removed finishes its in-flight poll rather than being killed — it is asked to stop
  after its current long-poll returns.

This fits the existing supervision tree naturally: pollers are already independently supervised
children with stable ids (`{Poller, type, index}`), so add and remove are `Supervisor.start_child/2`
and `terminate_child/2`.

Off by default (`poller_autoscaling: false`) for one release, since it changes runtime behavior
against the server in ways that are best observed before becoming the default.

### Test plan

* Scale-up and scale-down deltas start and stop the expected number of children.
* Bounds are respected in both directions.
* Scale-down throttle prevents thrashing under alternating decisions.
* A removed poller completes its in-flight poll before stopping.
* Disabled by default: no scaler process exists unless enabled.

## WK-4 — Worker-scoped interceptors and plugins

### Current state

Interceptors are process-wide, attached to the `Connection`, not per-Worker and not categorized. Two
Workers sharing a connection cannot have different interception. There is no `WorkerPlugin` hook for
customizing construction or run lifecycle.

### Design

**Worker-scoped interceptors.** Accept `interceptors:` on `Worker.start_link/1`, composed *after*
connection-level interceptors. Worker-scoped ones see Worker-stage operations
(`:execute_workflow`, `:execute_activity`, `:execute_nexus_operation`) and inherit the existing
`Temporal.Common.Interceptor` contract unchanged — including the property that an interceptor
without an `operations/0` callback only receives `:client_rpc`, so adding this cannot break existing
interceptors.

**Worker plugins**, reusing the `Temporal.Client.Plugin` behaviour shape from `client-design.md`
rather than defining a second one:

```elixir
defmodule Temporal.Worker.Plugin do
  @callback init(config) :: {:ok, state} | {:error, term()}
  @callback worker_options(state, options :: keyword()) :: keyword()
  @callback interceptors(state) :: [module() | {module(), term()}]
  @callback on_start(state, worker :: pid()) :: :ok
  @callback on_shutdown(state, worker :: pid()) :: :ok
  @optional_callbacks worker_options: 2, interceptors: 1, on_start: 2, on_shutdown: 2
end
```

### Test plan

* Worker-scoped interceptors compose after connection-scoped ones, in order.
* Two Workers on one connection have independent interceptor stacks.
* Plugin `worker_options/2` reaches the supervisor; `on_start`/`on_shutdown` fire once each.
* An interceptor declaring only `[:client_rpc]` sees no Worker stages.

## WK-5 — Two-phase shutdown

### Current state

`Worker.shutdown/2` (`worker.ex:67`) takes one timeout used as a single budget for the whole
drain-and-stop sequence (`shutdown_deadline/1`, `:258`). There is no distinct grace period followed
by force-cancel, and no dedicated error type when the force phase expires. Its own moduledoc
describes it as "one shared graceful-shutdown budget."

### Design

Split the budget explicitly:

```elixir
Worker.shutdown(worker, graceful_timeout: {30, :second}, force_timeout: {10, :second})
```

* **Graceful phase** — pollers stop, in-flight tasks run to completion. Activities receive
  `{:temporal_activity_cancel, :worker_shutdown}`, which the existing code already sends
  (`worker.ex:115`) and which `activity-design.md` upgrades to a structured reason.
* **Force phase** — remaining tasks are killed via `Process.exit(:kill)`, preserving today's genuine
  advantage over Node.
* **Expiry** — raise `Temporal.Worker.ForcedShutdownError` naming the tasks that would not die,
  rather than returning a bare `:timeout`.

`shutdown/2` with a plain integer keeps working, mapped to `graceful_timeout` with a default
`force_timeout` — so the common call site is unchanged and only the keyword form is new.

### Test plan

* Graceful phase alone completes when tasks finish in time.
* Force phase kills tasks that ignore cancellation.
* `ForcedShutdownError` names the surviving tasks.
* Legacy integer timeout maps to the graceful budget.
* Activities observe `:worker_shutdown` as a structured cancellation reason.

## Dependencies

```
client-design.md (CL-5 Plugin behaviour)
  └─> WK-4 (Worker.Plugin reuses the shape)

WK-5 ──> activity-design.md (structured :worker_shutdown cancellation reason)
WK-2 ──> testing-design.md  (versioning routing needs live-server integration tests)
```

## Test posture

Existing coverage is 17 files / 136 tests, uniformly unit-level with mocked transport and
fixture-based replay. That style is a genuine strength and should be preserved for everything
deterministic. Two areas here cannot be covered that way and need live-server integration tests:
deployment-version routing (WK-2) and poller autoscaling (WK-3), since both are driven by server
responses the SDK does not generate.

The cross-SDK replay interop fixtures (`typescript_interop_test.exs`) must keep passing throughout —
they are the only cross-SDK correctness check in either project's test tree.

## Out of scope

* Replacing the OTP supervision tree.
* Rewriting the Workflow cache eviction policy.
