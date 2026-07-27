# TypeScript SDK Parity Specs

Nine specs addressing the gaps in [`../typescript_sdk_comparison.md`](../typescript_sdk_comparison.md),
one per subsystem. Written 2026-07-24.

**Target is `temporalio/sdk-typescript` and `sdk-core` semantics.** The Erlang SDK
(`temporal_sdk`) was reviewed as inspiration for determinism handling and contributed two ideas —
recorded environment reads and a richer nondeterminism payload — but it is not the parity target.

**Compatibility budget: breaking changes are allowed** (pre-1.0). Each spec states its own breaks.

## The specs

| Spec | Gaps | High-impact | Breaking |
|---|---|---|---|
| [data-conversion](2026-07-24-data-conversion-design.md) | 5 | 3 | Yes — `PayloadCodec` arity, `RetryPolicy` validation |
| [workflow](2026-07-24-workflow-design.md) | 7 | 2 | Yes — `CancellationScope.cancel/1` |
| [client](2026-07-24-client-design.md) | 5 | 1 | Yes — `AsyncActivity.*_by_id` |
| [worker](2026-07-24-worker-design.md) | 5 | 2 | Yes — deployment validation |
| [activity](2026-07-24-activity-design.md) | 5 | 1 | Yes — cancellation reason surface |
| [testing](2026-07-24-testing-design.md) | 5 | 1 | Yes — mock cancellation cause |
| [nexus](2026-07-24-nexus-design.md) | 4 | 4 | Yes — operation token format |
| [otel](2026-07-24-otel-design.md) | 3 | 1 | No |
| [cloud](2026-07-24-cloud-design.md) | 3 | 0 | No |
| [live-server tests](2026-07-25-live-server-tests-design.md) | 14 | 4 | n/a — tests only |

The live-server spec is a second-pass addition. The first nine describe *features*; it describes
the *coverage* that would have caught the four defects those features shipped with. See
`../typescript_sdk_comparison_2.md` for how those were found.

## Build order

```
1. data-conversion   DC-2 SerializationContext gates client + activity.
                     Nothing else should land first.

2. testing (TE-1)    Makes integration tests run by default.
                     Every later spec's integration tests depend on it.

3. client (CL-1)     Default gRPC retry. Highest impact-to-effort item
                     in the effort; independent of everything else.

4. worker (WK-2)     Deployment/versioning validation. Currently the
                     only surface in the SDK with zero test coverage.

5. workflow (WF-1)   Cancellation scopes. Largest single piece of work;
                     warrants its own implementation plan.

6. activity, remaining worker/client/data items — parallelizable.

7. nexus  ──> otel   OTel Nexus spans need the Nexus handler abstraction.

8. cloud             Reuses client's retry interceptor and plugin behaviour.
```

## Cross-spec dependencies

```
data-conversion DC-2 ──┬─> client CL-5
                       ├─> activity AC-4
                       └─> workflow WF-3

client CL-1 ───────────┬─> cloud CD-1
                       └─> activity AC-5
client CL-2 ─────────────> testing TE-2
client CL-5 ───────────┬─> worker WK-4
                       └─> cloud (ApiKey plugin)

workflow WF-1 ─────────┬─> workflow WF-2
                       └─> activity AC-1
workflow WF-5 ─────────┬─> nexus NX-1
                       └─> otel OT-1

worker WK-5 ─────────────> activity AC-3
activity AC-1 ─────────┬─> testing TE-3
                       └─> cloud CD-2 (same cancellation idiom)

nexus NX-1 ──────────────> otel OT-1
testing TE-1 ────────────> integration tests in every spec
```

Three behaviours are defined once and reused rather than duplicated. If a spec appears to
reimplement one, that is a mistake to catch in review:

* `Temporal.Client.RetryInterceptor` — client, cloud
* `Temporal.Client.Plugin` — client, worker, cloud
* `Temporal.Activity.CancellationDetails` — activity, worker, testing

## Two decisions worth re-reading before implementation

**No Workflow sandbox** (`workflow-design.md` WF-7). Gap 1 in the comparison — ranked highest
production impact — is deliberately descoped. No official SDK on a comparable runtime ships one:
the .NET README states outright that .NET lacks a sandbox and ships an `.editorconfig` telling users
to *disable* the analyzer rules that fire on Workflow code; Go ships static analysis as a separate
binary; TS's V8 isolate is available because JS has cheap isolates and BEAM has no equivalent
primitive. What is specified instead is diagnostics, a documented safe-equivalent surface, and
seeding `:rand` in the Workflow process so the default path is safe. A compile-time checker and a
.NET-style runtime guard are recorded as deferred options with the evidence for revisiting them.

**No pluggable determinism strictness** (`workflow-design.md` WF-7). The Erlang SDK offers lenient
and strict check modules. `Temporal.Workflow.CommandSignature` already matches `sdk-core` exactly and
documents at length why option fields must not be compared. A strict mode would let users opt into
false nondeterminism, and a Workflow Task that fails the check fails forever.

## Correction to the comparison document

`typescript_sdk_comparison.md` §"Workflow" states that this SDK's replay-signature validation detects
"option-level changes like retry policy or headers." It does not.
`apps/temporal_workflow/lib/temporal/workflow/command_signature.ex:6-36` deliberately excludes
inputs, headers, timeouts, retry policies, priority, memo, search attributes, cron schedules, task
queues, and Build ID behaviour, and documents why — matching `sdk-core`. The comparison was produced
by static reading without executing code; this line is inaccurate and no spec here builds on it.
