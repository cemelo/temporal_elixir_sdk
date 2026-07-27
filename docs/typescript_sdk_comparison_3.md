# TypeScript SDK comparison — third pass

> **Status.** The defect list below has been worked through; see the "Resolution" section at the
> end for what is closed, what changed shape along the way, and what is still open. The findings
> are left as originally written so the record of what was wrong stays intact.


Seven independent Opus review agents, one per area, no shared context — the same method as the
first two passes, with the same instruction set as pass 2: locate implementing code with a
`file:line` citation or report `MISSING`, and separately assess whether code is *reachable* from
the public call path rather than merely defined. TypeScript reviewed at `bf38692` — the **same
commit** as both prior passes — so every difference below is movement on the Elixir side. Elixir
reviewed at `d5993ea` (branch `feat/data-conversion-parity`, 2026-07-25).

Corrections to the record: two premises carried in earlier docs are wrong and are corrected here.
TS **does** codec-encode memo (`workflow-client.ts:1350`, `workflow-codec-runner.ts:162-169`) —
Elixir now matches, so that's fine — and the TS OpenTelemetry package has moved to
`contrib/interceptors-opentelemetry-v2/`, which is what this pass compared against.

## Outcome

The parity effort is working: every gap pass 2 listed as closed was re-verified closed *and
reachable* (Nexus completion callbacks, handler-side interception, the client-side Nexus API,
batch replay, the activity-side serialization context, standalone-Activity interception stages).
Cloud coverage now *exceeds* TS — all 76 CloudService RPCs wrapped, plus pagination streams and
async-op polling TS lacks.

But the verify-rather-than-trust posture found **a substantial layer of defects underneath the
closed gaps** — code that exists, compiles, and passes its tests but does not work, plus several
cross-SDK wire-format incompatibilities no test can catch because the suites only round-trip
against themselves.

### Defects: shipped but broken (fix first)

| # | Defect | Where | Why it matters |
|---|---|---|---|
| 1 | **Nexus operation token wire format is cross-SDK incompatible.** Elixir writes `"v" => 1` and requires it on decode; TS emits no `v` and *rejects* tokens where `v` is present and ≠ 0 (`packages/nexus/src/token.ts:61-68,95-97`). | `operation_token.ex:38-46,58-61` | Bidirectionally broken interop. The moduledoc claims "the format other SDKs emit and parse" — it is not. `operation_token_test.exs` round-trips only against itself, locking the wrong format in. One-line fix. |
| 2 | **Nexus trace propagation crashes the caller when OTel is on.** Elixir puts a *map* under a `_tracer-data` header; TS injects flat W3C string keys (`instrumentation.ts:71-75`). The map hits `to_string/1` in `client/nexus.ex:220` → `Protocol.UndefinedError`; on the workflow path it lands in a `map<string,string>` proto field → encode failure. Handler-side extraction always returns `[]`, so handler spans are detached roots even Elixir→Elixir. | `open_telemetry.ex:156-161`, `trace_context.ex:27-32` | Converts "no tracing" into "no Nexus". The OTel tests are vacuous — they assert the header is *absent* because no exporter is configured in the test VM — which is why this survived two passes. |
| 3 | **Nexus request links attached with the wrong proto type.** `context.links` are `nexus.v1.Link` structs forwarded verbatim into a `repeated common.v1.Link` field; TS converts via `convertNexusLinkToTemporalLink` (`workflow-helpers.ts:152-164`). | `workflow_run_operation.ex:158` → `workflow.ex:615` | Any Nexus start carrying caller links fails at protobuf encode. No test drives a non-empty `links` through `start/4`. |
| 4 | **Nexus-backed starts omit `on_conflict_options`.** TS sets `attachCompletionCallbacks: true` et al. (`workflow-helpers.ts:110-114`); Elixir sets only `USE_EXISTING`. | `workflow_run_operation.ex:55-63` | On a retried start that attaches to an existing run, the completion callback is never attached — the caller hangs until timeout. The exact user-visible bug pass 2 fixed (#1), reintroduced through a different door. |
| 5 | **`Workflow.replaying?/0` is task-global, not per-activation.** Computed once as `previous_started_event_id > 0`, which is true on *every* task after the first. TS is per-activation. | `runtime.ex:2107,358` | `Workflow.Logger`, `Workflow.Metrics`, and `Workflow.sink/1` emit **nothing after the first Workflow Task**, including from newly-executed code. The correct predicate already exists (`replaying_commands?/1`, `runtime.ex:820`) but is not used. Tests set `replaying?` by hand, so this is invisible to the suite. |
| 6 | **Local-activity retry backoff blocks the Workflow Task.** Backoff is `Process.sleep(backoff)` inside the workflow task; TS converts backoffs past `localRetryThreshold` into a server-side timer (`workflow.ts:355-400`). | `local_activity.ex:126`, awaited at `runtime.ex:923` | With the default retry policy, attempt 6 sleeps 32 s inside a task whose default timeout is 10 s → WFT timeout, replay, repeat. Both the workflow and activity reviewers flagged this independently. |
| 7 | **Poller autoscaling is dead code.** The supervisor starts `PollerScaler` but never puts `:poller_scaler` into the options the pollers read, so `PollerScaler.report(nil, …)` no-ops forever. Even if wired, `scale_up` would collide with static poller child-spec ids. | `supervisor.ex:249-264` vs `poller.ex:67-73` | `docs/capabilities.md:175` lists "autoscaling pollers" as delivered; it is inert. Unit tests drive the scaler directly and bypass the broken edge; the live test asserts only non-breakage. |
| 8 | **Worker plugin `on_start`/`on_shutdown` never fire.** `Plugin.notify/3` has zero production callers — only tests call it directly. | `worker/plugin.ex:46-54`; absent from `worker.ex`, `supervisor.ex` | The documented "lives exactly as long as the Worker" lifecycle hooks are never invoked. Config contribution (`Plugin.apply/1`) *is* wired. |
| 9 | **`Activity.cancellation_details/0` returns `nil` on the production path.** The managed-heartbeat path sets `cancellation_requested?` but never `cancellation_details`; only the mailbox-message branch (mock env, worker shutdown) sets details. | `context.ex:344-376` vs `:327-336`; broker has the details at `heartbeat.ex:291` | Server-requested cancellation of any real activity yields no details. Only mock-environment tests cover the taxonomy, so the suite can't see it. Related: 4 of 6 `CancellationDetails` reasons (`:not_found`, `:paused`, `:reset`, `:timed_out`) have no production producer at all. |
| 10 | **Standalone activities crash the worker executor.** `metadata/2` dereferences `task.workflow_execution.workflow_id` unguarded; the field is absent for standalone activities, which the SDK's own activity client can start. | `worker/executor/activity.ex:85-86` (the sibling at `executor.ex:126-127` guards correctly) | Ship-blocking for the standalone-Activity feature added in the parity effort. |
| 11 | **The pass-2 header-codec fix covered half the surface.** Three *encode* paths still run the codec (signal/query headers `workflow/handle.ex:553-563`, activity start `client/activity.ex:137-146`, schedule `spec.ex:322-331`), and **both inbound paths codec-*decode*** headers (`runtime.ex:2125-2126`, `activity/executor.ex:147`). `Codec.decode_one_uncodeced/2` was written for this and has zero callers. | see left | Data-conversion and extensions reviewers found this independently. Under an encryption codec, `_tracer-data` on workflow start is written plaintext but read through the decode chain — OTel propagation still breaks, the exact failure pass 2's fix targeted. |
| 12 | **Failure payloads carry an all-nil serialization context — including `namespace`.** `ConversionContext` never injects namespace the way `Connection.encode/decode` does; all 8 failure-conversion call sites are unscoped. | `conversion_context.ex:47-50` vs `connection.ex:331-337` | A namespace-keyed codec mis-keys or crashes on every failure it encodes. |
| 13 | **Nexus handler errors: everything unexpected → retryable INTERNAL.** Only `ArgumentError`/`{:bad_request, _}` are recognized; TS maps the full `HandlerError` taxonomy (`conversions.ts:73-120`). Unregistered service and unparseable request are both retried forever. | `executor/nexus.ex:229-240,64-65,120` | Permanent failures spin. There is no user-facing way to signal NOT_FOUND / NOT_IMPLEMENTED / RESOURCE_EXHAUSTED / non-retryable INTERNAL. |
| 14 | **`NexusHandlerFailureInfo` is not decoded** — inbound handler failures fall into the catch-all and become `ApplicationError{type: "UnknownFailure"}`, losing type and retry behavior. `ResetWorkflowFailureInfo` likewise. | `failure/converter.ex:215-217`; proto exists at `message.pb.ex:141-155` | The failure branch under the just-shipped client-side Nexus API. |
| 15 | **Cloud client rejects callable API keys.** Binary-only, raises on a function; TS resolves `() => string` per call. `Plugin.ApiKey` — built for exactly this — has no hook into the Cloud client. Scoped `authorization` metadata is also clobbered (`cloud/client.ex:113-114`). | `cloud/client.ex:233-234` | Cloud keys expire; long-lived Cloud automation breaks. Also documented-but-nonexistent: the `RESOURCE_EXHAUSTED` backoff claim at `cloud/client.ex:22-23` (flagged removed in pass 2, still claimed). |
| 16 | **Custom slot-supplier policies get fabricated inputs.** Every call site uses the zero-info arity, so `normalize/1` stamps `type: :activity, task_queue: nil` on every reservation and `release` always reports `:completed`, even for crashes. | `slot_supplier.ex:108-110`; call sites `poller.ex:38-59`, `eager_dispatch.ex:50-72` | A policy attached to the workflow supplier is told it's managing activity slots. The live test asserts `outcome in [...]` — satisfied trivially by the constant. |
| 17 | **Time-skipping is not wired into the client.** `create_time_skipping/1` returns a plain client; skipping happens only via `workflow_result/3`, which has zero callers, zero tests, zero docs beyond one moduledoc line. No Worker is ever started against the Java test server anywhere in the repo. | `test_workflow_environment.ex:77-101,172-187` | The headline feature of the time-skipping environment — "await a result and time skips" — is opt-in, undiscoverable, and unvalidated end to end. |

### Semantic divergences worth a decision

- **Default payload converter is `ErlangTerm`** (`binary/erlang-term`). Every payload an Elixir
  client/worker writes by default is unreadable by Go/Java/TS/Python and the Web UI. Decode is
  tolerant (falls back to JSON), so interop is one-directional: Elixir reads others, others cannot
  read Elixir. This also breaks Elixir→TS **trace propagation** (the `_tracer-data` carrier is
  erlang-term-encoded; TS→Elixir works, Elixir→TS does not). Either flip the default to a
  JSON-compatible composite or document this as a hard fork from cross-SDK interop.
- **No composite payload converter.** TS composes `undefined → binary → protoJson → protoBinary →
  json` by encoding type (`payload-converter.ts:191-239`); Elixir has exactly one converter slot,
  so Protobuf and JSON are mutually exclusive.
- **OTel span names/attributes share nothing with other SDKs.** `temporal.<stage>` +
  `temporal.workflow.id` vs TS/Go/Java's `RunWorkflow:<type>` + `temporalWorkflowID`. The moduledoc
  claims cross-SDK comparability; existing Temporal dashboards will not light up. Also: the
  workflow-side Nexus caller span gets no service/operation/endpoint attributes at all
  (`runtime.ex:1182` doesn't pass them into the stage input).
- **Unknown activity type fails non-retryably** (`type: "ActivityNotRegistered"`,
  `non_retryable: true`); TS fails retryably (`'NotFoundError'`). During a rolling deploy, an
  activity landing on an old worker is permanently failed instead of retried onto a new one.
- **`encodeCommonAttributes` is forced on** whenever any codec is configured — every failure
  message becomes `"Encoded failure"` on the wire with no opt-out; TS defaults off, opt-in.
- **gRPC retry shape**: 20 ms initial / factor 2.0 / **no jitter** / no `RESOURCE_EXHAUSTED`
  1 s floor, vs TS 100 ms / 1.7 / ±20% jitter / 1 s for RESOURCE_EXHAUSTED. No jitter means
  synchronized retry storms. (Pass 2's "code-list drift" claim is stale — the retryable-code sets
  now match exactly; only the backoff differs.)
- **Keepalive off by default**; TS defaults on (30 s). 70 s idle long-polls are exactly what
  keepalive exists for.
- **No deadlock detection / bounded workflow-task execution** (TS: `isolateExecutionTimeout` 5 s).
  A spinning workflow wedges its worker process permanently with no failed-task response.

### Remaining feature gaps, by severity

**High**
- `envconfig` equivalent (TOML profiles + `TEMPORAL_*` env vars) — missing entirely; every other
  SDK ships it (`packages/envconfig`).
- Worker/core metric set (`temporal_worker_task_slots_available`, task latencies, poller counts…)
  — total telemetry surface is 7 `:telemetry` events; no slot/cache/latency metrics under any name,
  no Prometheus/OTLP exporter story.

**Medium**
- Typed client error hierarchy (TS has ~20 typed errors incl. `WorkflowExecutionAlreadyStartedError`,
  `ScheduleAlreadyRunning`); Elixir surfaces raw `%GRPC.RPCError{}`s. Includes
  `grpc-status-details-bin` decoding — without it, Update-with-Start failures are opaque
  `MultiOperationExecutionFailure`s.
- Serialization-context wiring, remaining holes: client update args/outcome
  (`client/workflow.ex:577`, `update_handle.ex:102` — the design doc claims this is wired; it is
  not), signal-with-start signal args (`workflow.ex:206`), schedule action input/memo, all of
  `AsyncActivity`, activity *failure* responses (`worker/executor/activity.ex:69`), worker-side
  Nexus (`executor/nexus.ex:127,277`). Payload *converters* (vs codecs) get no context at all,
  and `with_serialization_context/2` replaces rather than merges. Workflow runtime uses one
  workflow-level context for everything — activity args encode under the parent's context but
  decode under the activity's (encode/decode asymmetry for any identity-keyed codec).
- Nexus response links: still open verbatim from pass 2 (`pushResponseLink`); the building blocks
  (`Link.to_link/1`, `link_to/1`) exist with no production caller.
- Assertion→failure interceptor covers only `:execute_workflow` — an `ExUnit.AssertionError` in a
  signal/update/query handler still fails the WFT and retries forever, the exact hang the
  interceptor exists to prevent. Also: a Worker built with `interceptors: [...]` *replaces* the
  connection's interceptors, silently dropping `AssertionInterceptor` (a repo test does this).
- Workflow introspection queries: `__stack_trace`, `__enhanced_stack_trace`,
  `__temporal_workflow_metadata` (+ handler `description` options, `getCurrentDetails`/
  `setCurrentDetails`). The blocked-reason data exists in the runtime but is never surfaced; the
  UI's call-stack tab is blank against Elixir workers.
- User metadata (`summary`/`details`) on commands — timers, activities, children show nothing in
  the UI; `user_metadata` exists only on client start paths and is passed raw (never
  converted/codec'd).
- `setDefaultUpdateHandler` — dynamic updates buffer forever (default signal/query handlers exist).
- Search-attribute deletion: `nil` values must omit the `type` metadata (`search_attributes.ex:52-60`
  always writes it) — server-side deletes likely misbehave. Typed-SA surface is minimal
  (no typed collection, no validation, no reverse type mapping).
- Client-side memo decode — memo is codec-encoded on send but `describe`/`list` return raw proto
  (ciphertext under an encryption codec). More broadly, all describe/list/count results are raw
  protos where TS decodes into idiomatic structs.
- `maxTaskQueueActivitiesPerSecond` (server-enforced) — still open from pass 2; poller never
  populates `task_queue_metadata`.
- `workflowFailureErrorTypes` (fail Workflow *Execution* on nondeterminism instead of retrying the
  task forever) — still open from pass 2.
- Worker introspection: `status/1` returns `alive?` + raw supervisor children; the slot/cache data
  exists but isn't aggregated (TS `WorkerStatus`).
- MockActivityEnvironment: no interceptors option, and 10 of 27 context fields never settable
  (`retry_policy`, `priority`, `is_local?`, timeouts…) — `Context.cancellation` is never set, so
  `on_cancel/1`/`with_cancellation/1` are silently inert under the mock. Relatedly `local?/0` is
  permanently `false` even in real local activities (no producer for `:is_local?`).
- Activity pause/reset handling: heartbeat-response flags are read into booleans (pause) or ignored
  entirely (reset); TS cancels with typed failures.
- Replay: interceptors not forwarded (`replayer.ex:223-232` — a workflow whose behavior depends on
  them replays differently), no type→module resolution for mixed streams, batch API not re-exported
  from `Temporal.Testing`.
- Downloader prefers a `PATH` binary over the pinned version (`downloader.ex:72-79`) — contradicts
  its own pinning contract; CI and laptop silently diverge.
- Failure fidelity: decoded failures drop stack traces and the original proto (lossy re-encode on
  propagation); `ApplicationFailure.category` (BENIGN) unsupported; unknown failure info becomes a
  retry-matchable `"UnknownFailure"` application error.
- `client-name`/`client-version` gRPC metadata not sent; no `GetSystemInfo` capability probe; no
  lazy connection; no health service; no scoped `with_deadline`/`with_metadata`/abort.

**Low (selection)**
- `Trigger`, `inWorkflowContext()`, handler deregistration, `unsafe.now/random`, per-workflow
  `failureExceptionTypes`, `CancellationScope.current()`, child-workflow handle
  (signal/firstExecutionRunId — `start_child` never awaits start), `sleep` duration clamping,
  history save/load fixture helpers, per-call download TTL/checksums, worker-level
  identity/dataConverter, `nonStickyToStickyPollRatio` (absolute count exists),
  `Worker.runUntil`, `replaceClient`, poller/slot default divergences (2 pollers vs TS's
  min(10, slots); WFT slots 100 vs 40; sticky timeout 5 s vs 10 s; heartbeat throttle default
  60 s vs 30 s), `maxCachedWorkflows` not memory-derived, no slot/cache cross-validation,
  payload size guard, `'default'` activity fallback, `Info.base64TaskToken`/`activityRunId`/
  `inWorkflow`/`workflowNamespace`, metric tag cardinality (activity metrics carry
  workflow_id/run_id/attempt), local-activity interceptors inert, `Payloads` module and
  `TestService` Sleep/SleepUntil are tested dead code.

**Explicit non-goals** (assessed and dismissed): `packages/lambda-worker` (Lambda lifecycle;
no BEAM analogue — its OTLP-export packaging is the only transferable idea),
`contrib/strands`/`openai-agents`/`ai-sdk` (ecosystem integrations, not SDK features),
`nyc-test-coverage` (`mix test --cover` covers Elixir natively), bundler/V8 options (N/A),
V8 sandbox (documented design divergence, matches .NET's position).

### Test-suite blind spots this pass exposed

A recurring pattern: tests that exercise the unit but not the edge that connects it to production.

- OTel injection tests assert the trace header is **absent** (no exporter in the test VM) — every
  propagation test is vacuous, which is how the Nexus crash survived two passes.
- `operation_token_test.exs` round-trips only against itself — no cross-SDK fixture pins the wire
  format, so it certifies the *wrong* format.
- Poller-scaler and plugin-lifecycle tests drive the target directly, bypassing the (missing)
  production wiring.
- Cancellation-reason tests run only against the mock environment's message branch, not the
  heartbeat-manager path real activities use.
- `payloads_memo_test.exs` tests a module with zero production callers.
- `attributes_test.exs:44` asserts a value both branches return — cannot fail.
- Zero tests: `cancellation_type` dispatch (three defaulting call sites), time-skipping with a
  Worker, `create_from_existing_server`, standalone-activity task decode, activity pause/reset,
  long local-activity backoff, `replaying?/0` from user code.

The cheapest systemic countermeasure is cross-SDK wire fixtures: check in payloads/tokens/headers
produced by the TS SDK and assert Elixir round-trips them (and vice versa via the live suite).
That single class of test would have caught #1, #2, #3, the ErlangTerm trace carrier, and the
OTel attribute divergence.

### Suggested fix order

1. The Nexus interop cluster — #1 token format, #2 trace header, #3 link proto, #4
   `on_conflict_options`, #13 handler errors, #14 failure decode. Small diffs, all on the branch
   this repo just shipped; together they make Nexus actually usable cross-SDK.
2. `replaying?/0` (#5) — one-predicate swap already present in the codebase; unblocks all
   workflow observability.
3. The header/serialization-context completions (#11, #12, plus the client-side holes) — finishes
   what `a1a611b` and pass 2 started, and this branch is named for it.
4. The "shipped-but-dead" worker features (#7, #8, #16) — either wire or delist from
   `capabilities.md`.
5. Local-activity timer backoff (#6) and the standalone-activity crash (#10).
6. Then the feature backlog, `envconfig` and typed errors first.

---

## Resolution

Every defect in the table above is closed, along with several of the Medium gaps and both of the
`envconfig` / metrics greenfield items. Each fix landed with a test that fails against the
pre-fix code; where that was not possible to demonstrate cheaply, the commit says so.

> **Superseded in part.** A fourth review pass re-verified these closures independently and found
> that several were closed less completely than this section claims — and that some defects in
> shipped code sit underneath them. Read
> [the fourth-pass comparison](typescript_sdk_comparison_4.md) alongside this one; where they
> disagree, pass 4 is the later evidence. This document is left as written so the record of what
> was believed at the time stays intact.

### Defects closed

| # | Defect | Where it was fixed |
|---|---|---|
| 1 | Nexus operation token wire format | `operation_token.ex` — `v` no longer emitted, accepted only when absent or zero. The test now pins a real TypeScript-generated token instead of round-tripping our own output, which is what let this survive two passes. |
| 2 | Nexus trace header crashed the caller | `trace_context.ex` gained `put_flat/2` and `fetch_flat/1`; Nexus stages use them, Workflow and Activity headers keep the payload form. Header construction is now one shared function (`Temporal.Common.NexusHeader`). |
| 3 | Nexus request links wrong proto type | `Temporal.Nexus.Link` converts both directions between `nexus.v1.Link` and `common.v1.Link`, dropping links it cannot represent rather than failing the operation. |
| 4 | Callbacks dropped on a retried start | `on_conflict_options` set, Nexus request id reused, and a `nexus-operation-token` callback header added — which also let the describe-and-poll workaround go, saving two RPCs and up to 5s of blocking per start. |
| 5 | `replaying?/0` task-global | Now positional, sharing one definition with the patch APIs. `replaying_history_events?/0` added for the query/validator distinction. Replayer marks its runs replay-only. |
| 6 | Local-activity backoff blocked the task | Bounded by `:local_retry_threshold` and the remaining task budget, then the full yield-and-resume mechanism landed on top of the guard. The replay probe assumed the yield always fell on attempt 1; pass 4 found and fixed that. |
| 7 | Poller autoscaling dead | `:poller_scaler` injected into poller options; counts seeded from the static pollers; dynamic pollers given their own child-spec id namespace so the scaler cannot delete supervisor-declared children. |
| 8 | Plugin lifecycle hooks never fired | Plugins applied in `Worker.start_link/1`; `on_start` and `on_shutdown` fire from the real lifecycle, with a raising `on_start` stopping the tree rather than returning a half-started Worker. |
| 9 | `cancellation_details/0` nil in production | The reason now travels through the heartbeat manager's status. `activity_paused` and `activity_reset` are read; NOT_FOUND notifies the broker. |
| 10 | Standalone Activities crashed the executor | `metadata/2` guards the absent Workflow Execution; namespace falls back to the connection's; the failure path is Activity-scoped like complete and cancel. |
| 11 | Header codec asymmetry | One encode and one decode implementation in `Temporal.Common.Payloads`, used by all seven call sites. Decode never raises — an unreadable field returns as a `RawValue`, so Workflows already in flight stay replayable. |
| 12 | Failure payloads had no namespace | `ConversionContext` pins the namespace from the context's own field; it previously fell back to a fully empty context whenever `serialization_context` was `nil`, which is every fresh connection. |
| 13 | Nexus handler errors always retryable | `Temporal.Failure.NexusHandlerError` with the full type set and per-type retry defaults; unregistered service is NOT_FOUND, unparseable request NOT_IMPLEMENTED. |
| 14 | `NexusHandlerFailureInfo` not decoded | Added in both directions, along with `ResetWorkflowFailureInfo`, above the struct catch-all with a comment saying why the ordering matters. |
| 15 | Cloud client rejected callable API keys | Resolved per request, with caller-supplied auth no longer clobbered — see "Closed in the follow-up pass". |
| 16 | Slot-supplier context fabricated | Real slot info and outcomes at every call site; the release moved out of `after`, which could not see how the block ended. |
| 17 | Time skipping not wired into the client | The environment hands out a time-skipping client; `supports_time_skipping?/1` is public; `sleep/2` returns one shape in both modes. |

### Found while fixing, not in the original report

- **Interceptors could be skipped on first use.** `Temporal.Common.Interceptor` read
  `function_exported?/3` directly, which answers false for a module that has merely not been
  *loaded* yet. An interceptor was therefore treated as handling only `:client_rpc` on exactly the
  first call that used it. It surfaced as a test that passed alone and failed in the full suite.
- **Eager activity dispatch over-released a slot** when the reservation had returned `:full`,
  silently raising a Worker's effective Activity concurrency.
- **A scale-down/scale-up cycle stranded a poller** through an off-by-one in `PollerScaler`.
- **`Exception.format_stacktrace([])` renders as `"\n"`**, which was going on the wire as a stack
  trace consisting of one blank line, indistinguishable from a real one.
- **The hand-rolled TOML writer** returned iodata where a binary was required for a quoted key —
  caught immediately by the round-trip property test, which is why that test exists.

### Semantic divergences resolved

- `encode_common_attributes` is now **opt-in and off by default**, matching TypeScript. It
  previously enabled itself whenever any codec was configured, so adding a codec for compression
  silently replaced every failure message with `"Encoded failure"`.
- Unknown Activity type now fails **retryably**, so a rolling deploy no longer permanently fails an
  Activity that landed on an old Worker.
- The **composite payload converter** exists, so protobuf and JSON are no longer mutually
  exclusive. `ErlangTerm` remains the default — `data_converter: :standard` selects the cross-SDK
  chain in one line, and a guard test asserts the default has not moved.
- **Serialization context is now per-operation.** The rule is written down in
  `Temporal.Workflow.Codec`: a context identifies the payload's *writer*, not its reader. This is a
  breaking change for any codec keying on more than namespace.

### Closed in the follow-up pass

- **Client typed errors** and `grpc-status-details-bin` decoding, so an Update-with-Start race now
  reports the winning run rather than an opaque `MultiOperationExecutionFailure`.
- **Client read decoding** — `describe`/`list`/`count` return plain data across Workflow, Schedule,
  Activity, and Nexus, with memo decoded through the codec and the proto kept under `:raw`.
- **The remaining client serialization-context paths**: update args and outcome, signal-with-start
  signal args, schedule actions, and `AsyncActivity`.
- **`maxTaskQueueActivitiesPerSecond`**, **`workflowFailureErrorTypes`**, and a real
  `WorkerStatus` reporting run state, poller counts, slot usage, and cache size.
- **Cloud callable API keys**, resolved per request, with caller-supplied auth no longer clobbered.
  The moduledoc's `RESOURCE_EXHAUSTED` backoff claim was removed rather than implemented — the
  shared retry loop chooses its backoff before the call and never sees the status.
- **Nexus response links** (`pushResponseLink`), collected per operation so a failed task cannot
  leak a link onto an unrelated response.
- **Activity pause and reset** now fail with the typed `ActivityPause` / `ActivityReset`
  application errors, driven off the cancellation reason so the failure and
  `cancellation_details/0` cannot disagree.
- **`MockActivityEnvironment`** can set all ten context fields it previously left `nil`, including
  interceptors — which made Activity interceptors untestable in isolation.
- **`__stack_trace`**, with its BEAM limits documented rather than overclaimed.

### Still open

**This section was wrong when written, and pass 4 documents why.** Five connection features listed
in the Medium table above were never implemented, client-side Activity pause/cancel/reset was
closed only on the Worker side, and two blind-spot items (`Context.cancellation` under the mock,
time skipping with a real Worker) remained exactly as reported. See
[the fourth-pass comparison](typescript_sdk_comparison_4.md) for the verified list.

The two TypeScript features below are still deliberately not ported:

- **`nyc`-style Workflow coverage tooling.** TypeScript needs it because Workflow code runs in a
  bundled V8 isolate its coverage tool cannot see into. Elixir Workflows are ordinary modules in
  the same BEAM, so `mix test --cover` instruments them already.
- **The V8 sandbox.** Documented as a design divergence in `docs/determinism.md`, matching the
  .NET SDK's position. `Runtime.run/4` seeds the process random from the run id, which covers the
  incidental nondeterminism a sandbox would otherwise catch.

Two limits are inherent rather than unimplemented, and are documented where they bite:

- **Stack traces are best-effort on BEAM.** Both `__stack_trace` and `__enhanced_stack_trace`
  report the block reason reliably, but frames are subject to tail-call elimination and the
  emulator's backtrace depth. See `format_stack_trace/1`.
- **No Workflow Task heartbeating while local Activities run.** Other SDKs' cores heartbeat the
  Task, which is why their `localRetryThreshold` can exceed the Task timeout. Here the yield
  threshold is additionally clamped by the remaining Task budget.
