# Live-Server Test Coverage — Design

**Status:** Complete — all three tiers delivered 2026-07-25
**Date:** 2026-07-25
**Target:** the live-server suite in `temporalio/sdk-typescript` `packages/test` (reviewed at `bf38692`)
**Depends on:** `2026-07-24-testing-design.md` TE-1, already delivered — `mix test` runs
`:integration` tests against a real ephemeral server by default, so tests written here run without
further harness work.

## Why this exists

Four defects shipped during the parity effort and were found only by a second review pass, not by
the test suite:

| Defect | Would a live test have caught it? |
|---|---|
| Nexus completion callbacks never populated (`:callback_list` read from a field that is never set) | **Yes** — any async Nexus operation test fails outright; the caller never completes |
| Workflow Headers codec-encoded, breaking trace propagation under an encryption codec | **Yes** — TS's `test-custom-payload-codec.ts` exercises exactly this |
| Nexus handler-side OTel spans unreachable (executor had no interceptor pipeline) | **Yes** — a handler-side span assertion fails |
| `Workflow.Context` timeout fields added but never populated | **Yes** — TS's `test-integration-workflow-info.ts` asserts every field |

A fifth, `cancellation_scope(timeout:)` never checking whether its timer fired, *was* caught — by
the six live tests added at the end of that effort. That is the whole argument for this document:
the unit suite is 858 tests and green, and it did not notice any of the first four.

The pattern is consistent. Every one of these is code that **exists and compiles**. Unit tests
assert against the shapes the code produces; live tests assert against what the server does with
them. Only the second kind distinguishes "present" from "working".

## Baseline

TypeScript runs ~45 live-server test files. This SDK runs 4 files / 28 tests. Comparable, non-TS-
specific TS files total roughly 330 live cases.

Existing Elixir coverage (do not duplicate): root cancellation-scope propagation, eager Workflow
Task and Activity dispatch, local Activity retry and marker replay, Child Workflow cancellation
ordering, async completion by task token, standalone Activities, sticky-cache eviction and Worker
restart recovery, Signals/Queries/Updates, continue-as-new across sticky entries, Schedule CRUD,
Nexus Endpoint admin plus one **synchronous** operation, Worker Deployment listing, Task Queue /
batch / Operator reads, ephemeral CLI server, default retry across real RPCs, Workflow Semaphore,
scope timeout, single and bulk replay, non-retryable status.

## Scope

Three tiers, ordered by evidence rather than by TS file size. Tier 1 covers ground where we have
**already shipped a defect**; Tier 2 covers features built with **zero** live coverage; Tier 3 is
breadth.

---

## Tier 1 — regression cover for shipped defects

Highest priority. Each of these has a known, fixed defect behind it; the tests exist to stop it
coming back.

### LS-1 Nexus asynchronous operations

TS reference: `test-nexus-handler.ts` (13), `test-nexus-workflow-caller.ts` (16),
`test-nexus-temporal-operation.ts` (8).

Our only live Nexus test runs a *synchronous* operation, which is why the completion-callback
defect survived. Required:

* A Workflow-backed operation started via `Temporal.Nexus.Service` completes **asynchronously** and
  the caller observes the result. This is the direct regression test for the `:callback_list`
  defect — it fails if the callback URL does not reach the start request.
* The operation token round-trips: cancel the operation by token and observe the backing Workflow
  cancelled.
* A caller Workflow using `Workflow.start_nexus/5` receives the result, including across a Worker
  restart (token must survive; it deliberately carries no run ID).
* Duplicate start requests attach to the existing execution — assert exactly one Workflow ran.
* A Workflow already closed when the start call returns yields a synchronous result rather than a
  dropped callback. Currently implemented and **untested**.
* Links appear in both caller and callee histories.
* Handler errors map to the right Nexus error type and retry behaviour.

### LS-2 Serialization context and codec ordering

TS reference: `test-serialization-context.ts` (25), `test-serialization-context-codec.ts` (7),
`test-custom-payload-codec.ts` (6).

Two known problems here: Headers were codec-encoded, and
`Connection.with_serialization_context/2` still has zero production call sites, so client- and
Activity-side codec calls carry only `namespace`.

* A codec records the context it is handed for each of: Workflow argument, Workflow result, Signal,
  Query, Update, Activity argument, Activity result, Memo. Assert `workflow_id`/`run_id` present
  where the spec says they should be. **This test should fail today** on the client and Activity
  paths — that is the point; it pins the remaining gap.
* Headers survive an encryption codec unencrypted, and OpenTelemetry trace context still propagates
  through them end to end. Direct regression cover for the Header defect.
* Memo *is* codec-encoded while Header is not, asserted in the same run against the same codec.
* Codec ordering: two codecs, encode order forward, decode order reversed, verified through a real
  round trip rather than in-process.

### LS-3 Workflow info completeness

TS reference: `test-integration-workflow-info.ts` (12).

* Start a Workflow with every option set — execution/run/task timeouts, retry policy, cron, memo,
  search attributes, priority, parent — and assert each corresponding `Workflow.info()` field
  inside the Workflow. Regression cover for fields that existed and returned `nil`.
* Root and parent execution populated in a child Workflow.
* `attempt`, `history_length`, `history_size`, `continue_as_new_suggested` change as expected across
  a retry and a long history.

### LS-4 Interceptor and observability reachability

TS reference: `test-interceptors.ts` (7), `test-workflow-log-interceptor.ts` (6),
`test-activity-log-interceptor.ts` (9), `test-runtime-otel.ts` (4).

* Every declared interceptor stage fires during a real execution. Enumerate the stage list and
  assert each is observed at least once across a Workflow that exercises all of them. This is the
  generic form of the OTel-Nexus-handler defect: a stage declared but unreachable.
* An OTel exporter receives spans for client → Workflow → Activity → Nexus handler, with the
  handler-side span present and parented to the caller.
* Replay emits no duplicate spans.
* `Workflow.Logger` is silent on replay and emits on first execution, observed through captured
  logs during a real replay.

---

## Tier 2 — features with zero live coverage

Built during the parity effort, unit-tested only.

### LS-5 Worker Deployment versioning routing

TS reference: `test-worker-deployment-versioning.ts` (11), `test-worker-versioning.ts` (2).

Two Workers on different build IDs against one namespace; set current version and assert tasks route
to the intended Worker; assert a `:pinned` Workflow stays on its version across a version change and
an `:auto_upgrade` one moves. Nothing about this is observable without a server.

### LS-6 Worker tuning and poller autoscaling

TS reference: `test-worker-tuner.ts` (10), `test-worker-poller-autoscale.ts` (1).

Resource-based slot supplier under real load stays within `min_slots`/`max_slots`; a custom policy
is consulted for real tasks; poller autoscaling reacts to server scaling hints. The scaling hint
only arrives from a real server.

### LS-7 Worker lifecycle and shutdown

TS reference: `test-worker-lifecycle.ts` (9), `test-worker-heartbeats.ts` (7).

Graceful drain completes in-flight Activities; the force phase kills what ignores cancellation;
`ForcedShutdownError` names survivors; an Activity observes `:worker_shutdown` as structured
`CancellationDetails` and can checkpoint. Also: heartbeat throttling and heartbeat-timeout detection
against real server timing, which is where our push-based cancellation actually pushes.

### LS-8 Plugins and sinks

TS reference: `test-plugins.ts` (10), `test-sinks.ts` (9).

A client plugin's connect options and interceptors take effect on real calls; the `ApiKey` plugin
refreshes and retries once on a real `UNAUTHENTICATED`; a Worker plugin's `on_start`/`on_shutdown`
fire around a real Worker; `Workflow.sink/1` runs exactly once across a real replay.

### LS-9 Concurrent local Activities

TS reference: `test-local-activities.ts` (18).

Our unit test proves overlap and command ordering in-process. Needed live: a fan-out completes
correctly against a real server, the `LocalActivityDoBackoff` path (retry backoff exceeding the
Workflow Task timeout) yields a timer and resumes on a later task, and markers replay correctly.

---

## Tier 3 — parity breadth

### LS-10 Updates

TS reference: `test-integration-update.ts` (34) — their single largest live file; we have one test.

Validator rejection, update-with-start, `all_handlers_finished?` gating completion, unfinished-
handler warning on close, `current_update_info/0` inside a handler, update while the Workflow is
blocked, duplicate update IDs, and update outliving a Worker restart.

### LS-11 Payload converters and limits

TS reference: `test-payload-converter.ts` (18), `test-custom-payload-converter.ts` (4),
`test-payload-size-limits.ts` (4), `test-failure-converter.ts` (1).

Custom converter end to end; the protobuf converter round-tripping through a real server; behaviour
at the gRPC message-size limit; `encoded_attributes` failure encryption surviving a real
Workflow failure and being readable back.

### LS-12 Client error mapping

TS reference: `test-client-errors.ts` (14).

Real server status codes map to the intended Elixir error structs: not-found, already-started,
namespace-not-found, update-rejected, query-failed. This is exactly the class the retry
classification depends on, and mocks assert our own assumptions rather than the server's behaviour.

### LS-13 Replay and flags

TS reference: `test-integration-replay-and-flags.ts` (8), `test-replay.ts` (8).

Histories produced by older SDK flag combinations replay; a deliberate nondeterminism produces
`DeterminismError` with the expected `expected`/`actual`/`command_index`/`hint`; bulk replay over a
namespace halts on the first mismatch and names it.

### LS-14 Determinism sources

TS reference: `test-random-streams.ts` (16), `test-patch-and-condition.ts` (1),
`test-signal-query-patch.ts` (1), `test-signals-are-always-delivered.ts` (1).

`Workflow.random/0` and a bare `:rand.uniform/0` both replay identically against a real history
— the direct live check on the process-seeding change. Patch/deprecate-patch across a real
version change. Signals delivered even when sent while the Workflow is completing.

---

## Explicitly out of scope

These TS live tests have no Elixir analogue and should not be ported: `test-bundler`,
`test-isolation`, `test-nyc-coverage`, `test-worker-debug-mode`,
`test-worker-exposes-textencoderdecoder`, `test-worker-exposes-abortcontroller`,
`test-workflow-unhandled-rejection-crash`, `test-lambda-worker`, `test-extstore-*`,
`test-iterators-utils`, `test-interface-type-safety`. They exist to bridge V8 isolates, the
JS bundler, Node runtime specifics, or TS contrib packages.

`test-temporal-cloud.ts` (3) requires live Cloud credentials and is skipped in TS's own CI. Same
decision here: out of scope until credentials exist in CI, tracked in `2026-07-24-cloud-design.md`.

## Execution notes

* Tests go in `apps/temporal_test/test/`, tagged `:integration`, which now runs by default.
* Prefer one Worker per test file via `setup_all` — Worker startup dominates runtime.
* Anything needing two Workers (LS-5) or real timing (LS-6, LS-7) needs its own file and a longer
  `@moduletag timeout`.
* CI must run `mix test.ci`, which sets `TEMPORAL_REQUIRE_INTEGRATION=1` so an unavailable server
  fails rather than silently skipping. Without that, this entire document can quietly stop running.

## Delivery log

**All tiers complete.** Live-server tests went from 28 to 105.

**Tier 1.** Each of the four defects has a test
verified by reverting the fix, not by assertion:

| Item | File | Revert-verified against |
|---|---|---|
| LS-1 | `ls1_nexus_async_test.exs` (6) | Nexus callback — reverting yields `completion_callbacks: nil`, 1 failure |
| LS-2 | `ls2_serialization_context_test.exs` (6) | Header codec encoding — **found a third header path** |
| LS-3 | `ls3_workflow_info_test.exs` (5) | `Context` timeouts — reverting yields `left: nil, right: 600000` |
| LS-4 | `ls4_interceptor_reachability_test.exs` (6) | Stage reachability — removing `:start_timer` yields `declared but unreachable: [:start_timer]` |

LS-2 found a defect while being written: `Temporal.Client.Workflow.header/2` was a **third**
header-construction path still running the codec chain, after `Payloads.header/2` and
`Command.header/2` had both been fixed. A client-set `_tracer-data` header was encrypted under an
encryption codec. All three paths now carry the same comment saying they must agree.

The prediction in this spec's own success criteria was wrong in an instructive way. LS-2 was
expected to fail on "client and Activity paths"; the client path turned out to be *fine* for
context threading and broken for headers instead, and only the **Activity** path was missing
context.

That gap is now **closed**, not documented: `with_serialization_context/2` is wired into the
Activity executor, the Worker's Activity completion path, `WorkflowHandle` (signal, query,
terminate, result, update), and Workflow start. A codec can now select a key per Activity and per
Workflow, which is the use case DC-2 exists for. No test in this suite is allowed to stand as a
description of something unfixed — a failing test means work, not documentation.

**Tiers 2 and 3.** LS-5 through LS-14. Four more defects, each of which passed the unit suite:

| Defect | Found by | Consequence |
|---|---|---|
| A declared `versioning_behavior` was forwarded from an **unversioned** Worker | LS-5 | The server rejects the completed task; a Workflow declaring `:pinned` was unrunnable on any Worker without deployment options |
| A non-string Worker `:id` reached the wire as `worker_instance_key` | LS-5 | `Protobuf.EncodeError` inside every poll, in a loop, naming the proto field rather than the option |
| A **blocked** Update or Signal handler counted as finished | LS-10 | `all_handlers_finished?/0` returned true mid-handler, so the Workflow completed and the caller got "Workflow completed before the Update completed" — precisely the footgun the gate exists to prevent |
| `:max_receive_message_length` / `:max_send_message_length` | LS-11 | Documented connect options that raised `unknown keys` from `GRPC.Stub.connect`. The `grpc` library exposes no client-side message-size setting at all, so they were removed rather than left as a no-op |

Also corrected: `Connection.close/1` returned `{:ok, channel}` against a `:: :ok` spec.

## Success criteria

Tier 1 is done when each of the four shipped defects has a test that fails if the fix is reverted —
verify by reverting, not by assertion. LS-2 was expected to fail on first write against the client and Activity paths. It did, and the
gap it exposed was closed in the same pass rather than left tagged — `2026-07-24-data-conversion-design.md`
DC-2 is now genuinely complete.
