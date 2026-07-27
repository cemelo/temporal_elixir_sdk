# TypeScript SDK comparison — second pass

Seven independent Sonnet review agents, one per area, no shared context — the same method as
`typescript_sdk_comparison.md`. TypeScript reviewed at `bf38692`, the *same commit* as the first
pass, so every difference below is movement on the Elixir side.

Unlike the first pass, agents were instructed to **verify rather than trust**: locate implementing
code with a `file:line` citation or report `MISSING`, and separately assess whether new code is
*reachable* from the call path rather than merely defined.

## Outcome

All 37 gaps from the first pass verified closed with citations. The agents then found **11 new
issues**, four of them defects in code written during the parity effort — things that existed,
compiled, and passed tests but did not work.

### Defects found and fixed in this pass

| # | Defect | Why it mattered |
|---|---|---|
| 1 | **Nexus completion callbacks never populated.** `callbacks/1` read `context.callback_list`, a field that does not exist on `Nexus.Context` and is never set anywhere. | Every async Workflow-backed Nexus operation completed without notifying its caller. The caller hung until its own timeout. A shipped feature that never worked. |
| 2 | **Workflow Headers were codec-encoded.** `Payloads.header/2` was fixed to bypass codecs; `Command.header/2` — a second, separate path — still routed through `Codec.encode_one/2`. | An encryption codec encrypted trace headers. Interceptors read headers *before* they have a codec key, so this silently breaks OpenTelemetry propagation and diverges from every other SDK. The exact failure a comment I wrote warned against. |
| 3 | **Nexus handler-side OTel spans unreachable.** `:execute_nexus_operation` / `:cancel_nexus_operation` were declared, but the Nexus executor had no interceptor pipeline at all. | The moduledoc claimed "instrumented on both sides". Only the caller emitted a span; the handler emitted none and never extracted trace context. |
| 4 | **`caller_link/1` could never match.** Guarded on `is_binary(first)` while `context.links` holds structs. | Dead code inside dead code. |

Also corrected: two moduledocs that overclaimed. `Activity.Cancellation` said blocked-in-`recv`
cancellation worked for all sources — it now states precisely that server cancellation pushes (via
the heartbeat manager, which runs in its own process) and Worker shutdown does not. The Cloud
client claimed a `RESOURCE_EXHAUSTED` backoff adjustment that was never implemented; the claim is
removed.

### Remaining gaps, not yet closed

| Area | Gap | Impact |
|---|---|---|
| Client | No client-side Nexus client — TS ships `NexusClient` (`startOperation`/`executeOperation`/`getResult`/`describe`/`cancel`/`terminate`/`list`/`count`). Handler side exists here; caller side does not. | Medium-High |
| Client | Standalone Activity client has no semantic interception stages (TS has `ActivityClientInterceptor`). | Medium |
| Data | `Connection.with_serialization_context/2` has **zero production call sites** — client- and activity-side codec calls carry only `namespace`, never workflow/activity identity. Workflow-side is correctly scoped. | Medium |
| Nexus | `Link` is wired for the caller direction only; nothing pushes a response link back onto `StartOperationResponse` the way TS's `pushResponseLink` does. | Medium |
| Worker | Nexus worker-level interceptors now exist, but there is no task-queue-wide `maxTaskQueueActivitiesPerSecond` (server-enforced); ours is worker-local. | Medium |
| Worker | No `workflowFailureErrorTypes`, no `nonStickyToStickyPollRatio`, no batch replay API (TS `runReplayHistories`). | Low-Medium |
| Workflow | No `getLogAttributes`/`getMetricTags` interceptor hooks; no named deterministic random sub-streams. | Low |
| Client | `Schedule.create` bypasses semantic interception; retry code-list has drifted from TS's. | Low |
| Testing | `create_local` lacks typed options (namespace, search attributes); no test-scoped Nexus endpoint helpers. | Low |

## Test coverage by area

TS unit tests are sparse because the bulk of its coverage is live-server integration tests in
`packages/test`, which are not comparable per-package. Counts are for the equivalent package.

| Area | Elixir | TS (package) |
|---|---|---|
| Worker | 221 | 0 unit (~95 integration elsewhere) |
| Workflow | 166 | 4 unit (~109 integration elsewhere) |
| Client | 162 | 26 unit |
| Common / data | 87 | ~29–37 |
| Testing | 87 | 4 |
| Activity | 59 | 0 unit |
| Nexus | 46 | 21 |
| Cloud | 28 | 0 |
| OpenTelemetry | 17 | 24 (v1 + near-duplicate v2) |

## What this pass says about the first one

The first comparison was produced by static reading with no execution, and its own methodology note
said so. It found real gaps, but it could not distinguish "absent" from "present but broken" —
and three of the four defects above would have read as *closed* to that method, because the code
was there. Verification-with-reachability is what surfaced them.
