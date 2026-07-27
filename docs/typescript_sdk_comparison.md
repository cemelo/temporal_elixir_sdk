# Comparison with the TypeScript SDK

A feature and test-coverage comparison of this SDK against the official
[`temporalio/sdk-typescript`](https://github.com/temporalio/sdk-typescript), area by area: client,
worker, workflow, activity, testing framework, data conversion / core runtime, and the cloud / nexus /
observability extensions.

Elixir SDK reviewed at commit `3d88314` (2026-07-06). TypeScript SDK reviewed at commit `bf38692`
(2026-07-24). Findings are based on static reading of source and test files — no code was executed as
part of this comparison, and no test suites were run. This is a point-in-time snapshot of two actively
developed projects; some gaps noted here may already be in progress or closed upstream.

## Architecture: delegation vs. reimplementation

This framing explains why most of the gaps below exist.

**TypeScript** delegates almost everything below payload conversion to Temporal's shared Rust `core`
SDK, embedded via a NAPI bridge (`packages/core-bridge`, wrapping `sdk-core` as a git submodule). TS
code implements payload/failure conversion and hands off polling, gRPC transport, retries, and the
workflow state machine to Rust — the same engine Go, Java, Python, and .NET share.

**Elixir** does not. [`apps/temporal/lib/temporal.ex`](../apps/temporal/lib/temporal.ex) states it
directly: the implementation uses Elixir/OTP and direct gRPC; it does not delegate execution to the
parent Erlang SDK or to a native Core bridge. No NIF, no Rust, no port. The workflow state machine,
history replay/indexing, sticky-cache, and heartbeat throttling are all hand-implemented in OTP.

TS's protocol behavior (retry/backoff timing, replay semantics, sticky-cache eviction) is guaranteed
consistent with every other official SDK because they share one engine. Elixir's independent
reimplementation risks subtle protocol divergence and carries a materially higher long-term burden to
track upstream Core behavior changes by hand — but it's also a genuine strength in deployability: pure
BEAM, no native compilation, no cross-platform binary distribution.

## Top gaps across the whole SDK, ranked by likely production impact

1. **Workflow code has no deterministic sandbox** — nothing prevents non-deterministic calls, only
   detects them after the fact. TS enforces determinism structurally: workflow code runs inside a V8
   isolate with `Math.random`, `Date`, and I/O replaced by safe equivalents, backed by a companion
   lint plugin. Elixir workflow code is a plain BEAM process with unrestricted access to `:rand`, the
   network, the filesystem — divergence only surfaces as a `DeterminismError` on replay, in
   production, after the fact.
2. **Cancellation scopes don't cancel anything.** `Temporal.Workflow.CancellationScope` pushes/pops a
   boolean flag; it never links to the activities, timers, or child workflows started inside it.
   Calling `cancel/1` on a scope does not cancel any pending operation inside it — a core Temporal
   idiom (cancel this whole sub-tree, race a timeout against work) has no working implementation.
3. **No default gRPC retry** — every client call is one transient blip from failing. TS installs an
   exponential-backoff retry interceptor on every unary RPC by default. Elixir's
   `Temporal.Client.Service.rpc/5` has no retry layer at all outside two hand-written long-poll loops.
4. **Failure messages, stack traces, and Memo fields are never encrypted**, even when a codec is
   configured. The `encodedAttributes` mechanism is unimplemented, and
   `Temporal.Common.Payloads.memo/2` bypasses the codec chain entirely.
5. **No adaptive worker tuning, and Worker Deployment/Versioning is an untyped, untested passthrough.**
   Concurrency is a fixed-size semaphore with no resource-based autoscaling or pluggable slot
   supplier. `:deployment_options` is a raw keyword list with none of TS's builder validation, and
   nothing in the worker test suite exercises it at all.
6. **Nexus has no operation-handler abstraction, and zero OpenTelemetry tracing.** There is no
   equivalent of `WorkflowRunOperationHandler`, no typed/versioned operation token, no link-converter
   for cross-linking caller/callee workflow history. The OTel interceptor's own moduledoc admits:
   *"Nexus handlers are not intercepted, so no Nexus spans are produced."*
7. **Activities can only be cancelled cooperatively via polling** — no push-based signal. TS hands
   activity code a real `Promise`/`AbortSignal` that can be passed straight into `fetch` or any
   abort-aware library. Elixir cancellation is a mailbox message only observed when the activity
   happens to call `heartbeat/1`, `sleep/1`, or `cancellation_requested?/0`.
8. **The SDK's own test-environment tools are validated by tests that don't run by default.** All 22
   tests exercising `TestWorkflowEnvironment` end-to-end are tagged `:integration`/`:sandbox` and
   excluded from a plain `mix test` — only 14 lower-level unit tests run by default. TS's equivalent
   tests run unconditionally in every `npm test`.
9. **`RetryPolicy` has zero client-side validation and zero test coverage.** TS's `compileRetryPolicy`
   throws on non-positive backoff coefficients, zero intervals, or an inverted min/max interval.
   Elixir forwards whatever values it's given straight to the server, unvalidated.
10. **Local activities run sequentially, not concurrently.** `Runtime.start_local_activity/3` runs each
    local activity to completion synchronously before returning — the module's own doc comment notes
    "two local Activities therefore run in sequence, not in parallel."

## Client

Starting, signaling, querying, updating, and listing workflows; workflow/activity/schedule handles;
connection and namespace management. Reviewed: `apps/temporal_client` vs. `packages/client`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| No default gRPC retry | TS's `makeGrpcRetryInterceptor` auto-retries transient errors on every unary RPC (up to 10 attempts, exponential backoff). Elixir's `Service.rpc/5` has no such layer outside two long-poll loops. | High |
| No paginating `list` for Workflows/Activities | TS's `WorkflowClient.list()` auto-pages via an async iterable plus `intoHistories()`. Elixir returns one raw page; callers hand-loop `next_page_token` (Schedules/Deployments already use a `Stream.resource` pattern that wasn't applied here). | Medium |
| Async completion by-ID is workflow-only | `AsyncActivity.complete_by_id/fail_by_id/heartbeat_by_id/cancel_by_id` all require a `workflow_id` — there's no way to target a Standalone Activity by ID (only by task token), unlike TS's optional `workflowId`. | Medium |
| Narrower, inconsistent interceptor coverage | `signal_with_start`, `start_update_with_start`, and `describe` never route through `Interception.call` — cross-cutting concerns can't hook these three operations at the semantic layer. | Medium |
| No Connection/Client plugin system | TS's `ConnectionPlugin`/`ClientPlugin` hooks (used for Cloud auth flows) have no Elixir equivalent. | Medium |

### Elixir-only strengths

A full **Worker Deployment/Versioning v2 client** (describe, set-current/ramping-version, task
reachability — TS's client package has none of this, only the deprecated legacy `TaskQueueClient`); a
**batch operations client**; **Operator client** extras for search-attribute and Nexus-endpoint CRUD;
**pause/unpause/reset/delete/update_options** admin operations on both Workflow and Activity handles;
`Schedule.count/2` and `matching_times/3`; and `fetch_history_reverse` — none of these exist on TS's
equivalent client surfaces.

### Test coverage

Elixir: 14 files, 115 tests, 100% unit-level — every RPC mocked at the interceptor boundary, no live
server anywhere in the suite. TS: ~12 dedicated files (150+ cases) with a genuine mix — connection/
error-mapping tests are largely unit-style, but schedules, updates, standalone activities, and async
completion are integration tests gated by `RUN_INTEGRATION_TESTS`, run against a real server. Net
effect: none of Elixir's newer client-only features (Deployment routing, Batch ops, Operator
search-attributes/Nexus endpoints, pause/reset/delete) are verified against a live server anywhere in
this test tree.

## Worker

Worker lifecycle, polling, task-queue handling, slot/concurrency tuning, sinks, replay, graceful
shutdown. Reviewed: `apps/temporal_worker` vs. `packages/worker`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| No resource-based / custom slot supplier | `Temporal.Worker.SlotSupplier` is a fixed-size counting semaphore only — no CPU/memory-target autoscaling, no `CustomSlotSupplier` plugin interface for backpressure logic. | High |
| Worker Deployment/Versioning is an untyped, untested passthrough | `:deployment_options`/`:versioning_behavior` are raw keywords threaded to RPC calls with none of TS's builder validation or defaults, and no worker test touches this path at all (contrast TS's 11+2+2 dedicated tests). | High |
| No autoscaling poller behavior | Poller counts are static integers fixed at supervisor init; no server-feedback-driven scaling of poll concurrency. | Medium |
| No Worker-level interceptor/plugin surface | Interceptors are process-wide (via `Connection`), not per-Worker/categorized; there's no `WorkerPlugin` hook system for customizing construction or run lifecycle. | Medium |
| Single shared shutdown timeout | `Worker.shutdown/2` uses one budget for the whole drain+stop sequence — no distinct "grace period, then force-cancel" phases, no dedicated force-expiry error type. | Medium |

### Elixir-only strengths

A real OTP supervision tree (pollers, slot suppliers, rate limiters, and workflow cache independently
supervised, restart policies included) vs. TS's single-process event loop; a slot supplier that
**monitors queued waiters** so a poller killed mid-wait can never permanently strand a concurrency
slot; a directly unit-testable `rate_limiter.ex` GenServer; and **cross-SDK replay interop fixtures**
(`typescript_interop_test.exs`) that replay real histories captured from the TS SDK and verify
payload/codec round-tripping byte-for-byte — nothing in the TS suite tests against Elixir-generated
histories the other way.

### Test coverage

Elixir: 17 files, 136 tests, uniformly unit/deterministic (mocked transport, fixture-based replay,
`async: true`). TS: ~20 files, 110+ cases, blending mocked-native-worker unit tests with genuine
integration tests against a live/ephemeral server (deployment-versioning and replay-and-flags tests
connect to a real Temporal server). TS covers scenarios with no Elixir counterpart at all because the
features don't exist yet: resource-based tuner behavior, deployment versioning, poller autoscaling,
sinks, and plugins.

## Workflow

The deterministic context API workflow code is written against: signals, queries, updates, timers,
child workflows, continue-as-new, cancellation, patching. Reviewed: `apps/temporal_workflow` vs.
`packages/workflow`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| Cancellation scopes don't propagate | Nothing links a started activity/timer/child future to its enclosing scope. Calling `cancel/1` flips a boolean; it cancels nothing. No `withTimeout` composition. | High |
| No deterministic sandbox | Workflow code has unrestricted access to `:rand`, the network, the filesystem. Only after-the-fact replay-signature mismatch detects divergence. | High |
| Local activities run sequentially | `start_local_activity/3` runs synchronously to completion before returning, per its own doc comment — no concurrent local-activity fan-out, and no `LocalActivityDoBackoff` equivalent. | Medium |
| No workflow-scoped logging/metrics/sinks | No replay-aware `log`/`metricMeter`/`proxySinks` equivalent — raw `Logger` calls re-emit on every replay, and there's no metrics emission path from workflow code at all. | Medium |
| No `allHandlersFinished` / unfinished-handler policy | No bookkeeping of in-progress signal/update handlers — a workflow can complete or continue-as-new mid-handler with no warning, a known Temporal footgun TS explicitly guards against. | Medium |
| Narrower outbound-interceptor coverage | `start_timer`, `start_local_activity`, and `start_nexus` never route through `outbound()`/`intercept()` — only activity/child-workflow/signal-external do. | Medium |
| Thinner `WorkflowInfo`/`Context` | Missing execution/run/task timeouts, priority, root-workflow info, worker-deployment-version fields, and an "unsafe" nondeterministic-random escape hatch for read-only query/validator contexts. | Medium |

### Elixir-only strengths

`side_effect/1` — a "run once, record as a marker" primitive that's **absent from the current TS SDK
entirely**; process-per-attempt isolation for local activities (each attempt runs in its own monitored
BEAM process, hard-killed on timeout, structurally unable to reach workflow state); deterministic
`now/0`/`uuid4/0`/`random/0` that derive from the task timestamp / a run-ID-seeded PRNG rather than
recording a marker per call, verified not to grow history even under 500-iteration loops; and unusually
deep replay-signature validation testing (determinism mismatches across every command kind, including
option-level changes like retry policy or headers).

### Test coverage

Elixir: 7 files, ~106 tests, all fast in-process unit tests replaying hand-built history fixtures — no
real server, no time-skipping. TS: workflow coverage is spread across `test-workflows.ts` (~85 cases)
plus ~15 dedicated integration files and ~50 fixture workflows, run against a real test server /
time-skipping environment. Gaps with essentially no Elixir test coverage because the underlying
capability is missing or thin: cancellation-scope auto-cancellation (TS has a dedicated file plus 12
fixture workflows for this alone), `allHandlersFinished`, workflow-scoped sinks, and continue-as-new
(Elixir has exactly one test asserting command emission vs. TS's three dedicated fixture workflows and
full integration round-trips).

## Activity

Activity implementation context: heartbeating, cancellation, info access, interceptors, manual
completion. Reviewed: `apps/temporal_activity` vs. `packages/activity`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| Cancellation is poll-only, not push-based | No `AbortSignal`/cancelled-promise equivalent to hand to a blocking I/O call. Cancellation is only observed when the activity calls `heartbeat/1`, `sleep/1`, or `cancellation_requested?/0`. | High |
| No activity-scoped `log`/`metricMeter` | The `Context` struct has no logging or metrics field at all — every TS activity gets auto-tagged structured logs/metrics for free; Elixir activities get nothing built in. | Medium |
| No structured cancellation-reason API | Only a boolean `cancellation_requested?`; the reason is buried in a raised exception's message string rather than a queryable typed field (`notFound`/`timedOut`/`workerShutdown`/`paused`/`reset` in TS). | Medium |
| Thin `Info`/`Context` surface | Missing retry policy, priority, schedule-to-close timeout, heartbeat-timeout value, `isLocal`, and a public task-token accessor — `Executor.context/4` doesn't even populate retry policy/priority from the task. | Medium |
| No activity-scoped client accessor or DI convention | No `Context.current().client` equivalent for calling back to the server from inside an activity, and no documented closure-based DI pattern. | Medium |

### Elixir-only strengths

True forced cancellation via `Process.exit(:kill)` on worker shutdown — Node can't forcibly interrupt a
hung, non-cooperative Promise chain the way BEAM's process model does; per-activity process isolation
for natural fault isolation; and a supervised heartbeat-manager GenServer with its own retry/backoff,
deadline-aware throttling, and owner-death detection.

### Test coverage

Elixir: 3 files, 19 tests, fine-grained unit tests against `Context`/`Heartbeat` state. TS: ~11 files,
70+ cases, mixing mocked-environment unit tests with real integration tests. Notably,
`Temporal.Activity.Executor` — the module that actually runs the activity function — has no test file
inside `temporal_activity/test` at all; it's only exercised indirectly from a different app's test
suite.

## Testing framework

Tools the SDK gives its users for testing their own workflows/activities: time-skipping environments,
mock activity environments, replay testing. Reviewed: `apps/temporal_testing` (plus the
`apps/temporal_test` integration suite) vs. `packages/testing`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| Integration coverage is opt-in and silently skipped by default | All 22 tests exercising `TestWorkflowEnvironment` end-to-end are tagged `:integration`/`:sandbox` and excluded from a plain `mix test` unless `TEMPORAL_INTEGRATION=1` is set. TS's equivalent tests run in every default `npm test`. | High |
| Replay testing is misplaced relative to the testing package | `Temporal.Worker.Replayer` — arguably richer than TS's replay API for pinpointing mismatches — lives in `apps/temporal_worker`, not `temporal_testing`, and isn't documented or wrapped there. | Medium |
| Mock cancellation lacks a structured cause taxonomy | `MockActivityEnvironment.cancel/2` carries an opaque reason term, not TS's 6-way `ActivityCancellationDetails` (notFound/cancelRequested/paused/timedOut/workerShutdown/reset). | Medium |
| No workflow-assertion-to-failure interceptor | TS converts an `assert.AssertionError` thrown inside a workflow-under-test into a clean, non-retryable `ApplicationFailure`; Elixir has no analogous helper. | Medium |
| Ephemeral-server cache has no TTL | `Temporal.Testing.Downloader` caches a binary forever until the cache dir is manually cleared, versus TS's cache expiry plus version-pinning via env vars. | Medium |

### Elixir-only strengths

The Replayer performs field-by-field diffing of terminal commands and reports exactly which attribute
mismatched, versus TS's generic `DeterminismViolationError`; a `reset/1` on `MockActivityEnvironment` to
explicitly clear captured state between runs (TS has no reset — reuse accumulates cancellation state);
and a Docker-based sandbox environment (`create_sandbox/1`) with no TS counterpart at all.

### Test coverage

Elixir: 14 unit tests run by default (Downloader, MockActivityEnvironment, TestService,
TestWorkflowEnvironment-unit) plus 22 more that exist but don't run without an explicit
`mix test.integration`/`test.sandbox`. TS's `packages/test/package.json` globs unconditionally include
the equivalent environment and replay tests — every default `npm test` downloads and starts a real
time-skipping server. This is the sharpest default-run asymmetry found across the whole comparison.

## Data conversion, proto & core runtime

Payload converters/codecs, failure conversion, search-attribute typing, retry-policy representation,
and the underlying transport layer. Reviewed: `apps/temporal_common`, `temporal_proto`, `temporal` vs.
`packages/common`, `packages/proto`, `packages/core-bridge`.

### Feature gaps

| Gap | Detail | Impact |
|---|---|---|
| Failure message/stack trace can't be encrypted | TS's `encodedAttributes` mechanism moves `message`/`stackTrace` behind a codec; Elixir's failure converter never references it — these fields are always plaintext on the wire, and it's also an interop gap with other SDKs that do encode them. | High |
| `PayloadCodec` has no `SerializationContext` | No namespace/workflowId/activityId passed to `encode/decode` — blocks the standard multi-tenant, per-namespace key-selection pattern that's a first-class TS use case. | High |
| Memo fields bypass payload codecs | `Payloads.memo/2` calls `DataConverter.encode_map/2` directly, skipping the codec chain entirely — an encryption codec silently fails to protect Memo data, unlike TS where Memo (but not Header) is codec-encoded. | High |
| `RetryPolicy` has no validation | Zero checks for negative/zero backoff, inverted min/max interval, etc. — malformed policies are silently forwarded to the server. Zero dedicated tests exist. | Medium |
| No protobuf payload converter | No cross-SDK protobuf-message interop path — only `ErlangTerm` (BEAM-only) and `JSON` are available as default converters. | Medium |

### Elixir-only strengths

The `ErlangTerm` default converter preserves native Elixir terms — atoms, tuples, structs, non-string
map keys — losslessly via ETF, something no JSON-based default converter can do, with a documented
migration path back to JSON; and the failure-converter's codec chain is verified recursively through
nested `cause` chains in a single thorough unit test.

### Test coverage

Elixir: 6 files, ~31 cases in scope, all fast in-process unit tests. TS has dedicated files this area
lacks entirely: retry-policy validation (8 tests), payload-codec ordering across a live worker/server
(`test-custom-payload-codec.ts`, 6 tests), and serialization-context codec behavior (7 tests) — codec
ordering and cross-component round-tripping are untested in Elixir.

## Cloud, Nexus & OpenTelemetry

Three extension areas reviewed together: Cloud Ops API client, cross-namespace Nexus RPC, and
distributed tracing. Reviewed: `apps/temporal_cloud`, `temporal_nexus`,
`temporal_interceptors_opentelemetry` vs. `packages/cloud`, `packages/nexus`,
`contrib/interceptors-opentelemetry(-v2)`.

### Feature gaps

| Area | Gap | Impact |
|---|---|---|
| Nexus | No `WorkflowRunOperationHandler`/`TemporalOperationHandler`: no typed/versioned operation token, no link-converter for cross-linking caller/callee history, no callback-race protection, no single-start guard. | High |
| OpenTelemetry | Nexus handlers are entirely un-instrumented — the module's own moduledoc says so directly. TS has full inbound/outbound Nexus spans. | High |
| OpenTelemetry | Span attributes are limited to namespace/rpc/service — no workflow ID, run ID, activity ID, or update ID on any span. | Medium |
| OpenTelemetry | No span/context propagation for `continue_as_new` specifically. | Medium |
| Cloud | No scoped deadline/abort-signal/metadata context propagation, no configurable retry interceptor, no channel-args/keepalive surface on `Temporal.Cloud.Client`. | Medium |

### Elixir-only strengths

**Cloud:** a full resource-module layer (`Namespaces`, `Users`, `ApiKeys`, `ServiceAccounts`,
`ConnectivityRules`, `CustomRoles`, `NexusEndpoints`, `Account`) plus `Service.await/3` — a built-in
poll-to-terminal-state helper TS has no equivalent of; TS exposes only the raw generated `cloudService`
client. **Nexus:** full Endpoint administration (create/get/update-with-optimistic-concurrency/
delete/paginate) against the OperatorService — `packages/nexus` has no client-facing
endpoint-registration surface at all. **OpenTelemetry:** replay-safety is achieved by simply skipping
span creation during replay — simpler than TS's deterministic-ID-generator approach in its v2 package,
and not a deficiency, just a different tradeoff.

### Test coverage

**Cloud:** Elixir's 10 tests are mocked unit tests that validate real plumbing (one file regex-scans
every RPC declaration against the generated stub); TS's 3 tests require live Cloud credentials and are
skipped otherwise — Elixir's suite is arguably more useful in CI here. **Nexus:** Elixir's 14 tests
cover Endpoint CRUD thoroughly but have zero coverage of operation cancellation or token/link
semantics, because that capability doesn't exist yet; TS has ~100 integration tests across handler,
caller, cancellation, timeout, and codec-error scenarios. **OpenTelemetry:** Elixir's 11 unit tests use
a fake tracer with no real OTel SDK; TS's ~39 tests (v1+v2) are integration-style against a real
exporter and server, including replay via saved history fixtures.

## Test coverage overview

Rough counts gathered per area. "Style" summarizes whether the suite runs fully mocked/in-process or
exercises a real (or gated) Temporal server.

| Area | Elixir files | Elixir cases | Elixir style | TS files (relevant) | TS cases (approx.) | TS style |
|---|---|---|---|---|---|---|
| Client | 14 | 115 | 100% unit / mocked | ~12 | 150+ | Mixed; several suites gated on live server |
| Worker | 17 | 136 | Unit, fixture/mocked replay | ~20 | 110+ | Mixed mock + live-server integration |
| Workflow | 7 | ~106 | Unit, replay of built histories | ~15 + ~50 fixtures | 85+ (one file alone) | Integration / time-skipping server |
| Activity | 3 | 19 | Unit | ~11 | 70+ | Mixed unit + integration |
| Testing framework | 7 | 14 default-run + 22 gated off | Unit default; integration opt-in & excluded | ~2–3 | ~19 | Runs by default, real server |
| Data / core | 6 | ~31 | Pure unit, in-process | ~8 | ~47 | Unit + codec-ordering integration |
| Cloud | 2 | 10 | Unit, mocked stub | 1 | 3 | Gated on live Cloud creds (effectively skipped) |
| Nexus | 2 | 14 | Unit (endpoint-admin only) | ~10 | ~100 | Integration heavy, live/local server |
| OpenTelemetry | 1 | 11 | Unit, fake tracer | 2 (v1+v2) | ~39 | Integration, real exporter/server |

The recurring pattern: Elixir's suite is fast, deterministic, and almost entirely unit-level, mocking
the RPC boundary. TS leans much more heavily on integration tests against a real or time-skipping
Temporal server. This makes Elixir's suite cheaper to run but means several of its newer, Elixir-only
features (Deployment client, Batch ops, Nexus endpoint admin, cloud resource calls) have never been
verified against a live server in either SDK's test tree.

## Methodology

* Seven independent review agents (Claude Sonnet 5), each scoped to one area, ran in parallel with no
  shared context — client, worker, workflow, activity, testing framework, data conversion/proto/core,
  and cloud/nexus/OpenTelemetry together.
* Elixir SDK reviewed at commit `3d88314` (2026-07-06).
* TypeScript SDK reviewed at commit `bf38692` (2026-07-24), freshly cloned from
  `temporalio/sdk-typescript`.
* Findings are based on static reading of source and test files (function/module enumeration, grep,
  moduledoc/doc comments) — no code was executed, and no test suites were run as part of this
  comparison.
* Test-case counts are approximate (agents counted `test "..."` / `describe`+`it` blocks); treat them
  as orders of magnitude, not exact figures.
