# OpenTelemetry — Parity Design

**Status:** Draft — awaiting review
**Date:** 2026-07-24
**Target:** `temporalio/sdk-typescript` `contrib/interceptors-opentelemetry(-v2)`
**Source gaps:** `docs/typescript_sdk_comparison.md` §"Cloud, Nexus & OpenTelemetry" (OTel rows) + top-gap #6
**Build order:** Last. OT-1 depends on `nexus-design.md` and `workflow-design.md` WF-5; OT-2 and
OT-3 are independent and small.

## Scope

| ID | Gap | Impact | Breaking |
|---|---|---|---|
| OT-1 | Nexus handlers entirely un-instrumented | High | No |
| OT-2 | Span attributes limited to namespace/rpc/service | Medium | No |
| OT-3 | No span/context propagation for `continue_as_new` | Medium | No |

## Current state

`Temporal.Interceptors.OpenTelemetry`'s own moduledoc states the first gap outright:

> Nexus handlers are not intercepted, so no Nexus spans are produced.

`@outbound` covers `:start_workflow`, `:signal_workflow`, `:start_update`, `:start_activity`,
`:start_child_workflow`, `:signal_external_workflow`. `@inbound` covers `:execute_workflow` and
`:execute_activity`. Nexus appears in neither.

**The replay-safety approach here is good and should not change.** This SDK suppresses span creation
during replay (`info().replaying?`), where TS v2 uses a deterministic span-ID generator. The
comparison correctly frames this as a different tradeoff, not a deficiency: suppression yields one
span per logical operation with no duplicate-ID risk, at the cost of not being able to trace a
replay itself. Keep it, and keep applying it consistently to the new surfaces below.

Existing coverage is 11 unit tests against a fake tracer, versus TS's ~39 integration tests against
a real exporter and server.

## OT-1 — Nexus instrumentation

### Design

Add three stages, matching TS's inbound/outbound Nexus coverage:

* **`:start_nexus_operation`** (outbound, client and Workflow side) — span
  `StartNexusOperation`, injecting trace context into the Nexus request headers so the callee
  continues the caller's trace.
* **`:execute_nexus_operation`** (inbound, handler side) — span `RunNexusOperation`, extracting
  trace context from the request headers.
* **`:cancel_nexus_operation`** (inbound, handler side) — span `CancelNexusOperation`.

The outbound stage requires `workflow-design.md` WF-5, which adds `:start_nexus_operation` to
`Runtime.outbound/2`; without it there is no interception point to hook.

Propagation reuses `Temporal.Common.TraceContext` and the `_tracer-data` header convention already
established for Workflow and Activity stages — Nexus requests carry headers, so the mechanism
transfers directly. Do not introduce a second propagation format.

`@workflow_stages` gains the Workflow-side Nexus stage so replay suppression applies to it. A Nexus
operation started from Workflow code re-executes on every task exactly like an Activity does, so
omitting it would reintroduce the duplicate-span problem the suppression rule exists to prevent.

### Test plan

* Each of the three stages produces a span with the expected name and kind.
* Trace context propagates caller → handler; the handler span's parent is the caller span.
* The Workflow-side Nexus span is suppressed during replay.
* An operation without incoming trace context starts a root span rather than failing.

## OT-2 — Span attributes

### Current state

Attributes are limited to namespace, rpc, and service. No workflow ID, run ID, activity ID, or
update ID on any span — so a trace can show that a Workflow operation happened but not *which
execution* it belonged to, which is the first thing anyone looks for.

### Design

Adopt Temporal's cross-SDK attribute names so traces are comparable across SDKs and existing
dashboards work:

| Attribute | Applied to |
|---|---|
| `temporal.workflow.id` | Workflow, Activity, Update, Nexus spans |
| `temporal.workflow.run_id` | Workflow, Activity, Update spans |
| `temporal.workflow.type` | Workflow spans |
| `temporal.activity.id` | Activity spans |
| `temporal.activity.type` | Activity spans |
| `temporal.update.id` | Update spans |
| `temporal.nexus.service`, `temporal.nexus.operation` | Nexus spans |
| `temporal.task_queue` | all Worker-side spans |
| `temporal.attempt` | Activity and Workflow Task spans |

Two constraints:

* **Never attach payload contents.** Arguments and results may contain PII and are exactly what the
  payload codec exists to protect; putting them on a span would route them around the codec to the
  tracing backend in plaintext.
* Respect the existing `@description_limit` truncation for any free-text attribute.

### Test plan

* Each attribute present on its intended span types and absent elsewhere.
* No payload content on any span (assert on the full attribute map, not a spot check).
* Truncation applied to over-long values.

## OT-3 — continue-as-new propagation

### Current state

No span or context propagation specifically for `continue_as_new`. The new run starts a detached
trace, so a Workflow that continues-as-new hourly produces a disconnected trace per run with nothing
tying the chain together — which is precisely the case where tracing would be most useful.

### Design

* Inject the current trace context into the continue-as-new command's headers, so the successor run
  extracts it and continues the trace.
* Emit a `ContinueAsNew` span link — a link rather than a parent-child edge, because the successor
  run is a sibling continuation, not a nested operation, and modelling it as a child would produce
  an unbounded span-nesting depth for a long-running continued Workflow.
* Add `temporal.workflow.continued_from_run_id` to the successor's Workflow span.

Because continue-as-new is issued from Workflow code, replay suppression applies as it does to every
other Workflow stage.

### Test plan

* Successor run's Workflow span links to the predecessor's.
* `continued_from_run_id` attribute present and correct.
* Suppressed during replay.
* A chain of three continuations links end to end.

## Test posture

Current coverage is 11 unit tests against a fake tracer with no real OTel SDK. That verifies the
interceptor's own logic but not that the spans are well-formed, that context actually propagates
across a process or network boundary, or that the exporter accepts them.

Add integration tests against a real in-memory OTel exporter — not a fake tracer — covering:

* End-to-end trace across client → Workflow → Activity → Nexus handler.
* Replay of a saved history fixture emits no duplicate spans. This is the test that protects the
  replay-suppression property, and it is the one most likely to regress silently.

Enabled by `testing-design.md` TE-1. The fake-tracer unit tests stay; the integration tests are
added alongside.

## Dependencies

```
workflow-design.md (WF-5)  ──> OT-1 (outbound Nexus stage)
nexus-design.md (NX-1)     ──> OT-1 (handler abstraction to hook)
testing-design.md (TE-1)   ──> integration tests with a real exporter
```

## Out of scope

* Porting TS v2's deterministic span-ID generator. The replay-suppression approach is a deliberate,
  defensible tradeoff and switching would be a regression in simplicity for no correctness gain.
* Metrics. Workflow and Activity metrics are specified in `workflow-design.md` WF-3 and
  `activity-design.md` AC-2, emitted through `Temporal.Common.Telemetry` rather than through this
  interceptor.
