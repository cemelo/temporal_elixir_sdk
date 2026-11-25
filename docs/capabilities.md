# Capabilities and known limits

What this SDK supports, and where its behaviour differs from other Temporal SDKs. Every entry below
is backed by a test; the linked file is the one to read for exact semantics.

## Verified against other SDKs

Replay correctness is checked against histories this SDK did **not** produce:

* **Parent Erlang/Elixir SDK histories** — Activities, timers, cancellation of pending operations,
  retries, failed Workflow Tasks, and await-timeout patterns.
  [replayer tests](../apps/temporal_worker/test/replayer_test.exs)
* **TypeScript SDK histories** (`@temporalio/*` 1.27.0) — Activities, command ordering across
  Workflow Tasks, durable timers, server-retried Activities, Signals with Query handlers, and
  structured JSON payloads, plus bidirectional payload interoperability including byte-level
  re-encoding. The generator is checked in.
  [interop tests](../apps/temporal_worker/test/typescript_interop_test.exs) ·
  [fixtures](../apps/temporal_worker/test/fixtures/replay/typescript/README.md)

## Replay and determinism

Nondeterminism detection matches Temporal's `sdk-core`, which is the authoritative implementation
behind the Go, Java, Python, .NET, and TypeScript SDKs. Replay compares:

* the **kind** of each command,
* the **order** and count of commands, and
* the **identity** the operation is addressed by — Activity ID and type, Child Workflow ID and type,
  timer ID, Nexus endpoint/service/operation, external Signal target and name, external
  cancellation target, marker name and ID, and Update ID.

It deliberately does **not** compare options: inputs, headers, timeouts, retry policies, priority,
memo, Search Attributes, cron schedules, Task Queues, namespaces, or Build ID behaviour.

That exclusion is a correctness requirement, not a shortcut. Comparing options produces *false*
nondeterminism, which permanently fails a Workflow Task even though the Workflow code never changed,
and Temporal's recovery model assumes replay succeeds whenever the code is unchanged. Options drift
for reasons unrelated to Workflow code:

* The server resolves defaults before persisting — Activity retry policies, and a Child Workflow's
  Workflow Task timeout from cluster configuration that no client RPC exposes — and those defaults
  change between server versions.
* Payload bytes change whenever a Data Converter or payload codec changes, which is a supported
  operation on a running system.
* Other SDKs choose different option defaults, so comparing them breaks cross-SDK replay.

`sdk-core` compares a subset of the above: Activity id and type, Child Workflow id and type, timer
id, local-Activity sequence and type, and patch change id — and it gates even those behind
`CoreInternalFlags::IdAndTypeDeterminismChecks` so histories written before the check existed cannot
retroactively fail. It does *not* compare external Signal name or target, external cancellation
target, Nexus identity, or Update ID. This SDK does compare those four, because they identify which
operation is being addressed rather than how it is configured, and none of them is server-resolved.
[semantics tests](../apps/temporal_workflow/test/command_option_semantics_test.exs)

Trace context is still kept in the private `_tracer-data` header so it never reaches user code as a
user header.

## Deterministic time and randomness

`Workflow.now/0` reads the start time of the Workflow Task that produced the current command, and
`uuid4/0` and `random/0,1` draw from a stream seeded by the run ID. None of them records history, so
sampling in a loop is free; a replayed call returns the value the original task produced.

`side_effect/1` still records a marker, which is the point of it: it is for wrapping a genuinely
non-deterministic computation.

> **Upgrading.** These three used to record a `SideEffect` marker per call. An execution that called
> them before upgrading has markers in its history that the new code no longer emits, so let such
> executions drain before deploying.

## Local Activities

Each attempt runs in its own process, so user code cannot reach the Workflow scheduler. The outcome
is recorded as a `LocalActivity` marker and replayed without re-running user code. Retry policy,
backoff, non-retryable error types, start-to-close (enforced by killing the attempt),
schedule-to-close budget, cancellation between attempts, `:max_concurrent_local_activities` slots,
and heartbeat details carried across attempts are all supported. Activity modules written against
the server Activity API keep working; their heartbeats are redirected locally and never sent
upstream. [tests](../apps/temporal_workflow/test/local_activity_test.exs)

**Limits.** Local Activities run in sequence, not in parallel — the marker's position in the command
stream is what makes replay deterministic. A retry sequence is bounded by its schedule-to-close
budget rather than being carried across a Workflow Task boundary by a durable timer.

## Eager dispatch

`request_eager_execution: true` reserves a Workflow Task slot on a Worker in the same VM before
sending the flag, and drops the flag when no Worker can serve — so the server cannot hand back a task
this VM will not run. `eager: true` on an Activity sets `request_eager_execution` on the schedule
command, and the Worker runs the Activity Tasks the server returns inline against Activity slots.

A standalone Activity started with `request_eager_execution: true` is handled the same way: an
Activity slot is reserved first, and the task the server returns inline runs on that Worker.
[tests](../apps/temporal_worker/test/eager_activity_dispatch_test.exs)

**Limits.** Eager Activity dispatch additionally requires the server-side
`system.enableActivityEagerExecution` dynamic config. Temporal Server 1.32 and later default it to
**on**; older servers default it to off.
`signal_with_start` and `start_update_with_start` reject the option, because neither RPC returns an
eager Workflow Task.

## Interceptors

Besides the raw `:client_rpc` stage, semantic stages run before request conversion and around user
code:

| Layer | Stages |
| --- | --- |
| Client | `:start_workflow`, `:signal_workflow`, `:query_workflow`, `:start_update`, `:cancel_workflow`, `:terminate_workflow` |
| Workflow inbound | `:execute_workflow`, `:handle_signal`, `:handle_query`, `:handle_update`, `:validate_update` |
| Workflow outbound | `:continue_as_new`, `:start_activity`, `:start_local_activity`, `:start_timer`, `:start_child_workflow`, `:signal_external_workflow`, `:start_nexus_operation` |
| Activity | `:execute_activity` (remote **and** local; `input.is_local?` distinguishes them) |
| Nexus handler | `:execute_nexus_operation`, `:cancel_nexus_operation` |

An interceptor selects stages with `operations/0`, which defaults to `[:client_rpc]` so interceptors
written against the raw stage keep working unchanged; return `:all` for a cross-cutting concern.
Workflow stages wrap user code only, never replay bookkeeping, so an interceptor cannot reorder
commands. [tests](../apps/temporal_worker/test/interception_test.exs)

`signal_with_start`, `start_update_with_start`, and `describe` all run the client stages.

Local Activities run the `:execute_activity` stage too, so an Activity interceptor covers every
Activity in a Worker rather than only the ones that arrived on a Task Queue — the chain is handed
to the Workflow app as a Worker hook, since `temporal_activity` depends on the client and the
dependency cannot run the other way.

## Client surface

* **Schedules** — keyword options converted by `Temporal.Client.Schedule.Spec` (intervals and jitter
  as duration tuples, windows as `DateTime`s, calendar fields as integers, ranges, or tuples), with
  `from_proto/1` for read-modify-write. `update/3` takes a function and sends the describe response's
  conflict token, so a concurrent change is rejected; `:no_update` skips the RPC. `stream/2` follows
  pagination lazily. [tests](../apps/temporal_client/test/schedule_spec_test.exs)
* **Worker Deployments** — `set_current_version/4` and `set_ramping_version/5` read and resend the
  conflict token; Versions are addressed by deployment name and Build ID; ramp percentages are
  validated before any RPC. [tests](../apps/temporal_client/test/deployment_test.exs)
* **Nexus Endpoints** — `Temporal.Nexus.Endpoint` administers Endpoints with a `:worker` or
  `:external` target, optimistic updates, and lazy pagination.
  [tests](../apps/temporal_nexus/test/endpoint_test.exs)
* **Workflows starting Workflows** — `Temporal.Workflow.signal_with_start/5` signals another
  Workflow, starting it first if needed, as one server-side operation through the system Nexus
  endpoint. Server 1.32 needs `history.enableSignalWithStartFromWorkflow`.
  `:versioning_override` on a client start or `start_child/3` takes `:auto_upgrade`,
  `{:pinned, ...}` or `{:one_time, ...}`.
  [live test](../apps/temporal_test/test/ls19_workflow_signal_with_start_test.exs)
* **Nexus operations backed by an Update** — `operation "name", update: ...` in
  `Temporal.Nexus.Service` sends a Workflow Update and completes when it does. Operation tokens
  cover Workflow runs, standalone Activities and Updates in the cross-SDK format.
  [tests](../apps/temporal_nexus/test/workflow_update_operation_test.exs)
* **Nexus completion callbacks** — `:completion_callbacks` on a standalone Nexus operation names
  a Nexus operation for the server to invoke on completion; the handler receives a
  `Temporal.Nexus.Completion`.
  [tests](../apps/temporal_worker/test/nexus_completion_callback_test.exs)
* **Nexus payload identity** — callers and handlers both convert a Nexus operation's payloads
  under its endpoint, service and operation name, so a codec can choose a key per endpoint. A
  Workflow or Update a handler starts records that identity, and its outcome is written and read
  under it wherever the server propagates it back.
  [tests](../apps/temporal_worker/test/nexus_outcome_context_test.exs)
* **Time skipping** — `:time_skipping_config` takes keyword options
  (`Temporal.Client.TimeSkipping`), with `WorkflowHandle.poll_time_skipping/3` and
  `ScheduleHandle.set_time_skipping/3`.
* **Namespace lifecycle** — `Temporal.Client.Operator.soft_delete_namespace/3`,
  `restore_namespace/3` and `describe_namespace_restore/3`. No published dev-server build
  implements these RPCs yet, so the live test confirms only that the call reaches the server's
  dispatcher under the right method name, and will run the full delete-and-restore once one does.
  [live test](../apps/temporal_test/test/ls22_plan_coverage_test.exs)
* **Cloud Operations** — service-specific clients (`Temporal.Cloud.Namespaces`, `.Users`,
  `.ServiceAccounts`, `.ApiKeys`, `.NexusEndpoints`, `.Account`, `.ConnectivityRules`,
  `.CustomRoles`, `.Projects`, `.CallerRateLimits`) with lazy pagination and `Temporal.Cloud.Service.await/3` for the `AsyncOperation`
  most mutations return. A test checks every declaration against the generated stub.
  [tests](../apps/temporal_cloud/test/service_test.exs)

A caller starts a Nexus operation from Workflow code with `Temporal.Workflow.start_nexus/5`, or
without a Workflow through `Temporal.Client.Nexus`. The standalone client needs Temporal Server
1.32 or later with `nexusoperation.enableStandalone=true`.
[tests](../apps/temporal_test/test/ls15_nexus_client_test.exs)

## Large payloads

* **External storage.** `Temporal.Common.ExternalStorage`, set as `:external_storage` on a
  connection, stores payloads at or above a size threshold (256 KiB by default) through a driver
  and leaves a reference in Event History. Storing runs after the payload codecs and retrieving
  before them, and references use the `json/protobuf` `ExternalStorageReference` format the other
  SDKs write. A Workflow's command payloads are stored once, when the Worker completes the task,
  not each time replay re-encodes them. A storage failure fails the Workflow Task with
  `EXTERNAL_STORAGE_FAILURE`, or the Activity retryably. Experimental upstream.
  [tests](../apps/temporal_common/test/external_storage_test.exs) ·
  [live test](../apps/temporal_test/test/ls17_external_storage_test.exs)
* **Size limits.** A Worker reads its Namespace's payload limits and fails a task whose completion
  would exceed them with a `PAYLOADS_TOO_LARGE` cause instead of sending it.
  [tests](../apps/temporal_worker/test/payload_guard_test.exs)

* **Paginated completions.** Where the Namespace allows it, a Workflow Task completion too large
  for one gRPC message is sent as several pages and merged by the server, with the whole set
  resent if the server loses its buffer. A completion over the Namespace's recombined limit fails
  the task with `REQUEST_TOO_LARGE` instead of being sent.
  [tests](../apps/temporal_worker/test/completion_pages_test.exs) ·
  [live test](../apps/temporal_test/test/ls20_gated_features_test.exs)

**Limits.** The bundled drivers are local (`Driver.FileSystem`, `Driver.Memory`); there is no S3
or GCS driver, so shared storage means writing a `Temporal.Common.ExternalStorage.Driver`. Headers
and Search Attributes are never stored externally. There is no driver concurrency limit and no
payload cache.

## Worker and server coordination

* **Namespace probe.** A Worker calls `DescribeNamespace` once and publishes the capabilities and
  limits as `Temporal.Worker.NamespaceInfo`.
* **Heartbeats and shutdown.** `RecordWorkerHeartbeat` on an interval when the Namespace accepts
  them, and one `ShutdownWorker` call when the Worker stops.
  [tests](../apps/temporal_worker/test/heartbeat_test.exs) ·
  [live test](../apps/temporal_test/test/ls18_worker_protocol_test.exs)
* **Poller autoscaling.** Opt-in with `poller_autoscaling: true`, and automatic for a Worker with
  unconfigured pollers when the Namespace advertises `poller_autoscaling_auto_enroll`. Every poll
  reports the pool's target size.
* **Worker commands.** Where the Namespace sends them, the Worker polls a control queue and acts
  on what arrives, so the server can cancel a running Activity that never heartbeats.
  [tests](../apps/temporal_worker/test/commands_test.exs) ·
  [live test](../apps/temporal_test/test/ls20_gated_features_test.exs)
* **Resource ids.** Task completions, failures and heartbeats carry `workflow:<id>` or
  `activity:<id>`, and Worker heartbeats `worker:<grouping key>`. Every RPC also sends the
  `temporal-resource-id` header the API defines, so a proxy can route a call without reading its
  body. [tests](../apps/temporal_client/test/resource_header_test.exs)
* **Encoded headers.** `codec_headers: true` runs the payload codecs over headers a Workflow emits
  and decodes headers arriving at a Workflow or Activity.
  [live test](../apps/temporal_test/test/ls16_codec_headers_test.exs)

**Limits.** Heartbeats report host CPU and memory usage only when the `:os_mon` application is
running, and zero otherwise. Headers supplied through client APIs are not codec-encoded, with one
exception: the OpenTelemetry interceptor encodes its own trace header when
`encode_client_headers: true` is configured.

**Server flags.** Temporal Server 1.32 keeps several of these off by default; each has a dynamic
config key. The live suite turns them on to test against them.

| Feature | Dynamic config |
| --- | --- |
| Paginated Workflow Task completions | `history.enableWorkflowTaskCompletionPagination` |
| Worker commands | `frontend.WorkerCommandsEnabled` and `system.enableCancelActivityWorkerCommand` |
| Poller autoscaling by default | `frontend.pollerAutoscalingAutoEnroll` |
| Update-backed Nexus operations | `history.enableUpdateCallbacks` |
| `signal_with_start` from a Workflow | `history.enableSignalWithStartFromWorkflow` |
| Server-side time skipping | `frontend.WorkflowTimeSkippingEnabled` |

Three things no stable server implements yet: returning a standalone Activity's first task inline
with its start, delivering Nexus completion callbacks (Server 1.32 accepts them and does nothing),
and keeping the propagated Nexus identity on a handler-started Workflow. The suite covers them
anyway, against a second pinned server: `Temporal.Testing.Downloader.default_version(:cli_preview)`
names a prerelease CLI (`v1.9.4-time-skipping`) whose embedded server implements all three, and
[`PreviewServerTest`](../apps/temporal_test/test/ls20_gated_features_test.exs) runs them with
unconditional assertions. Override the build with `TEMPORAL_CLI_PREVIEW_VERSION`. That server needs
two more keys, which the test sets: `nexusoperation.enabledCallbackKinds=["nexusHandler"]` and
`activity.enableCallbacks=true`.

## Connection transport

mTLS (`:client_cert`/`:client_key` inline PEM or `_file` paths), a pinned server CA,
`:server_name_override` for SNI, HTTP/2 `:keepalive` with `:keepalive_timeout`, an HTTP CONNECT
`:proxy`, and `:max_receive_message_length`/`:max_send_message_length`. TLS defaults on for `https://`
targets and Temporal Cloud hostnames, and verification defaults to `:verify_peer`.

`:api_key` accepts a zero-arity function resolved per request, so a rotating credential takes effect
without reconnecting or restarting Workers.
[tests](../apps/temporal_client/test/connection_transport_test.exs)

## Worker resilience

Slot accounting under contention and after a queued caller dies, `try_acquire` saturation,
rate-limit pacing and start-up validation, fault injection (a failing completion RPC leaving no cache
entry, a flapping transport, a raising Workflow reported as a failed task rather than a Worker
crash), soak and leak checks over 500 Workflow Tasks and 25 Worker start/stop cycles, bounded-cache
invariants, and deregistration from eager dispatch on shutdown.
[resilience tests](../apps/temporal_worker/test/resilience_test.exs) ·
[lifecycle tests](../apps/temporal_worker/test/worker_lifecycle_test.exs)

## Metrics

The standard `temporal_*` metric set is published as `Telemetry.Metrics` definitions by
`Temporal.Telemetry.definitions/1`, so a Grafana dashboard written against a Go or TypeScript
Worker works against an Elixir one. The other SDKs get these from the Rust core; this SDK derives
them from the `:telemetry` events it emits. Names, types and tag sets are the contract, and are
guarded by a checked-in fixture.
[definitions](../apps/temporal_telemetry/lib/temporal/telemetry.ex) ·
[parity fixture](../apps/temporal_telemetry/test/fixtures/metric_parity.txt)

```elixir
children = [{TelemetryMetricsPrometheus.Core, metrics: Temporal.Telemetry.definitions()}]
```

`:temporal_telemetry_prometheus` is an opt-in wrapper providing a child spec and a `/metrics` Plug.
It bundles no HTTP server. [reporter](../apps/temporal_telemetry_prometheus/README.md)

**Implemented.** Client requests (`temporal_request`, `temporal_request_failure`,
`temporal_request_latency` and the three `long_request` counterparts, counted per gRPC *attempt*);
Worker and poller lifecycle (`temporal_worker_start`, `temporal_poller_start`,
`temporal_num_pollers`, `temporal_workflow_task_queue_poll_empty`/`_succeed`,
`temporal_activity_poll_no_task`, `temporal_nexus_poll_no_task`); slots
(`temporal_worker_task_slots_available`, `temporal_worker_task_slots_used`); the sticky cache
(`temporal_sticky_cache_hit`/`_miss`/`_size`/`_total_forced_eviction`); Workflow Tasks
(`temporal_workflow_task_execution_latency`, `..._failed`, `..._schedule_to_start_latency`); and
Activities (`temporal_activity_execution_latency`, `..._failed`, `..._cancelled`,
`temporal_activity_succeed_endtoend_latency`, `temporal_activity_schedule_to_start_latency`,
`temporal_activity_task_error`, `temporal_unregistered_activity_invocation`).

**Complete.** All 45 metrics sdk-core defines are emitted, including local-Activity, Nexus,
Workflow-outcome and replay latency. Names, types, tag sets and histogram boundaries are checked
against `sdk_core_metrics.txt`, transcribed by hand from sdk-core — a fixture generated from
`definitions/0` can detect drift but not a name that was wrong from the start, and the previous one
did not notice sixteen absent metrics. Three names this SDK publishes have no core equivalent
(`temporal_poller_start`, `temporal_activity_task_error`,
`temporal_unregistered_activity_invocation`, `temporal_activity_execution_cancelled`) and are
declared as ours rather than passing as portable.

**Deliberately absent.** `temporal_workflow_active_thread_count`. It counts threads in a Java or Go
Worker's thread pool; the BEAM has no such pool, so there is no bounded resource whose exhaustion
the number would warn about. Publishing a process count under that name would make a cross-SDK
dashboard read as though it meant the same thing.

**Gauges are polled, not event-driven.** `Temporal.Worker.Metrics.Collector` samples the slot
suppliers, poller count and sticky cache every 10 s (`metrics: false`, `metrics_interval_ms:` to
change), because emitting from inside the slot supplier would run reporter code in the process that
holds every poller for a task type. It emits a final zero-valued sample on shutdown so a
Prometheus-style reporter does not keep a dead Worker's gauges forever.

**Slot accounting changed.** `temporal_worker_task_slots_used` counts slots *running a task*, not
slots reserved by a poller about to go and look for one — matching `sdk-core`, and meaning an idle
Worker no longer reports itself as saturated. `Temporal.Worker.SlotSupplier.status/1` reports
`%{limit:, reserved:, used:}`, and `Temporal.Worker.SlotSupplier.Policy` gained optional `occupy/1`
and `vacate/2` callbacks.

**Metric tag cardinality is a closed allowlist**: `namespace`, `task_queue`, `workflow_type`,
`activity_type`, `operation`, `worker_type`, `poller_type`, `failure_reason`, `nexus_service`,
`nexus_operation`, `service_name`, plus any configured global tags. Workflow IDs, run IDs, Activity
IDs, attempts and raw exception messages are never tags — they stay on logs and spans, which is
where a single execution should be looked up. `Temporal.Activity.Metrics` and
`Temporal.Workflow.Metrics` used to copy the log tags onto their events; they now use the bounded
set (and the Workflow side gained the Namespace, which it was missing). Set
`config :temporal_common, :metric_tags, :legacy` to restore the old metadata.

**OTLP.** There is no maintained *official* OTLP metrics path on the BEAM —
`opentelemetry_experimental` is 0.5.1, last released 2024-03-19 — so this SDK does not depend on it
and ships no exporter for it. Feed `definitions/1` to a third-party OTLP-capable
`Telemetry.Metrics` reporter if you want one. Tracing is unaffected and fully supported through
`Temporal.Interceptors.OpenTelemetry`.

**Verified against `sdk-core`.** The histogram bucket ladders are transcribed from
`define_latency_buckets!` (`crates/common/src/telemetry/metrics.rs:55-105`) and pinned by a test
that writes them out literally, so drift in the implementation cannot hide behind a test that
reads it. The `worker_type` and `poller_type` tag values are checked against
`crates/sdk-core/src/telemetry/metrics.rs:720-750`. This matters because none of it fails loudly:
mismatched buckets make a percentile from this SDK mean something different from the same
percentile from a Go Worker on the same dashboard, and a mismatched `worker_type` makes a
grouped panel silently empty.

## Known gaps

Present in the TypeScript SDK, absent here:

| Area | Missing |
| --- | --- |
| Workflow | `inWorkflowContext` |
| Observability | Custom metric meter (`metricMeter`); a bundled OTLP metrics exporter (see [Metrics](#metrics)) |
| Observability | `corrupted_signals` and the resource-slot gauges |
| Payloads | S3 and GCS external storage drivers; typed transfer converters (`TypeInfo`) |
| Worker | per-Workflow `failureExceptionTypes` (the Worker-wide list exists; TS also keys it per Workflow type) |
| Worker | preserving Workflow Task boundaries during replay |

> This table was substantially wrong before the fourth review pass — it listed a dozen shipped
> features as missing, which is a worse failure than listing missing ones as shipped, because it
> steers readers away from working functionality. It is now verified row by row against the code.
> Known **defects** in shipped features are tracked separately in
> [the fourth-pass comparison](typescript_sdk_comparison_4.md), not here.

Behavioural divergences, all deliberate:

* **Default Data Converter.** `Temporal.Common.DataConverter.ErlangTerm` preserves atoms, tuples,
  structs, and non-string map keys. Use `Temporal.Common.DataConverter.JSON` on every participating
  client and Worker to exchange payloads with another SDK.
* **`use_workflow_build_id`.** TypeScript pins Activities to the Workflow's Build ID by default;
  this SDK defaults to `false`, matching the parent Erlang SDK. It is an option, so it does not
  affect replay either way; pass `use_workflow_build_id: true` to match TypeScript's runtime
  behaviour.
* **Operation IDs.** Activities and timers are named `activity-1`, `timer-1`; TypeScript numbers
  them from `1`. These *are* identity, so replaying another SDK's history requires passing `:id`.
* **Top-level `nil`.** Encoded as `binary/null`, the encoding TypeScript uses for `undefined`.
  Nested inside a structure it stays a JSON `null`.
* **Worker configuration.** Concurrency, telemetry, and logging are OTP application and Worker
  options rather than a global `Runtime` object.
