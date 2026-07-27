# Parity with the official .NET SDK

Baseline: `temporalio/sdk-dotnet`, cloned and measured 2026-07-25.

## Test coverage

| | .NET | This SDK |
| --- | --- | --- |
| `[Fact]` methods | 608 | — |
| `[InlineData]` cases | 33 | — |
| **Effective cases** | **~641** | **838** |

Measured by counting `[Fact]`, `[Theory]`, and `[InlineData]` attributes in
`tests/Temporalio.Tests`, versus `mix test` totals here. Test *counts* are a coarse metric across
languages — a `[Theory]` with `MemberData` expands to an unknown number, and the two suites divide
work differently — but on the metric available this SDK is at ~131% of the .NET suite, and the
requirement was "never lower".

Per-area .NET counts, for reference: Worker 285, Nexus 89, Client 77, Extensions 67, Common 52,
Workflows 36, Activities 23, Converters 12, Runtime 6, Testing 2.

## Feature parity

Checked by diffing .NET's public surface (`src/Temporalio`) against this SDK.

### Closed as part of this work

| .NET | Here |
| --- | --- |
| `Workflow.Mutex`, `Workflow.Semaphore` | `Temporal.Workflow.Mutex`, `Temporal.Workflow.Semaphore` |
| `Workflow.CurrentUpdateInfo` | `Temporal.Workflow.current_update_info/0` |
| `Workflow.AllHandlersFinished`, `HandlerUnfinishedPolicy` | `all_handlers_finished?/0`, `:unfinished_policy` |
| `ReplaySafeLogger`, `ReplaySafeMetricMeter` | `Workflow.Logger`, `Workflow.Metrics` |
| `Worker/Tuning`: `FixedSizeSlotSupplier`, `ResourceBasedSlotSupplier`, `CustomSlotSupplier`, `SlotInfo` | `SlotSupplier.Policy`, `.Fixed`, `.ResourceBased`, custom modules |
| `PollerBehavior` (autoscaling) | `Temporal.Worker.PollerScaler` |
| `WorkerDeploymentOptions`, `VersioningBehavior` | `Temporal.Worker.DeploymentOptions` |
| `ITemporalWorkerPlugin`, `SimplePlugin` | `Temporal.Worker.Plugin`, `Temporal.Client.Plugin` |
| `WorkflowReplayer` | `Temporal.Testing.Replayer` |
| `ActivityCancellationDetails` (6 reasons) | `Temporal.Activity.CancellationDetails` |
| Nexus operation handlers, tokens, links | `Temporal.Nexus.Service`, `.OperationToken`, `.Link` |
| `Priority`, timeouts, root/parent execution on `WorkflowInfo` | `Temporal.Workflow.Context` |

### Deliberately not ported

| .NET | Why |
| --- | --- |
| `Extensions.Hosting` | .NET dependency-injection hosting. The BEAM equivalent is a supervision tree, which `Temporal.Worker` already is. |
| `Extensions.DiagnosticSource` | .NET metrics plumbing. `:telemetry` is the BEAM equivalent and is already used. |
| `Extensions.Aws.Lambda` | Lambda request/response glue with no BEAM analogue. |
| `Bridge` | The Rust core bridge. This SDK is a pure-BEAM reimplementation by design — see `docs/architecture.md`. |
| `WorkflowTracingEventListener` | Detects work scheduled onto a non-deterministic .NET `TaskScheduler`. The BEAM has no equivalent construct to detect. |
| `Workflow.Instance`, attribute-based definitions | Reflect .NET's OO and attribute idioms; this SDK uses `use Temporal.Workflow` and module callbacks. |

### Known remaining gaps

| Gap | Note |
| --- | --- |
| `WorkflowStackTrace` (`__stack_trace` query) | Implemented (`runtime.ex:2506`), along with `__enhanced_stack_trace` and `__temporal_workflow_metadata` — but the answer is encoded with the Workflow's converter, so under the default `ErlangTerm` no other SDK or the Web UI can read it. Tracked in [the fourth-pass comparison](typescript_sdk_comparison_4.md). |
| `Workflow.CurrentBuildId`, `TargetWorkerDeploymentVersionChanged` | Deployment-version introspection from inside Workflow code; the Worker-side configuration is complete. |
| `GrpcCompression`, `DnsLoadBalancingOptions` | Connection tuning options not yet surfaced. |

## Integration coverage

`mix test` runs end-to-end tests against a real ephemeral server by default — see
`Temporal.Testing.IntegrationGate`. `apps/temporal_test/test/parity_integration_test.exs` covers
what a mocked RPC boundary cannot: the default retry interceptor across real RPCs, a Workflow
Semaphore bounding real concurrency, a cancellation scope timing out real pending work, replay of a
real recorded history, bulk replay via `stream_histories/3`, and a non-retryable status returning
promptly rather than being retried.

Still unit-only, and worth live coverage next: Worker Deployment version routing across two
Workers, poller autoscaling driven by server hints, Nexus link round-tripping between caller and
callee histories, and OpenTelemetry spans against a real exporter.
