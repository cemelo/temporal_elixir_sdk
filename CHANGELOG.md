# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-11-26

### Fixed

**Test servers no longer outlive a killed VM.** `TestWorkflowEnvironment` started the dev and
time-skipping servers directly, and every way of stopping them ran inside the VM. A VM killed
outright (a timeout, `kill -9`, a crash) left its servers running under init. On Unix each server
now runs under a shell that stops it when the VM's end of the port closes.

## [0.2.0] - 2026-11-25

The first release. There is no published version to upgrade from, so nothing here is breaking in
the semver sense — but several entries **do** change behaviour relative to what anyone tracking
`main` has been running. Those are collected under [Changed](#changed) with the reason and the
migration, because two of them can silently corrupt data rather than fail loudly.

### Added

**Cross-SDK payload encoding.** `Temporal.Common.DataConverter.Composite` builds a converter chain
the way the TypeScript SDK does, so protobuf and JSON are no longer mutually exclusive.
`DataConverter.Standard` (null → binary → JSON) and `StandardWithProtobufs` ship ready to use.

`ErlangTerm` **remains the default**, so nothing about the existing encoding moves. Selecting the
cross-SDK chain is one line:

```elixir
config :temporal_common, :data_converter, :standard
```

A guard test asserts the default has not changed, so this cannot drift silently in a later
refactor.

**`temporal_envconfig`** — a new app reading Temporal's shared `temporal.toml` client
configuration, so an Elixir client can be pointed at a cluster by the same file the Go, Python,
and TypeScript CLIs use. `Temporal.EnvConfig.load/1`, `load_profile/1`, `connect_options/1`,
`to_toml/1`, and a `Temporal.Client.Plugin` implementation for the idiomatic form:

```elixir
Temporal.Client.connect(plugins: [{Temporal.EnvConfig.Plugin, profile: "prod"}])
```

It is deliberately **not** a dependency of the `temporal` facade, mirroring TypeScript's separately
installed `@temporalio/envconfig`, so the TOML dependency stays out of everyone else's closure.

**`temporal_telemetry`** — the standard `temporal_*` metric set published as
`Telemetry.Metrics` definitions, which work with any BEAM reporter
(`telemetry_metrics_prometheus_core`, `peep`, `telemetry_metrics_statsd`) without SDK-specific
code. `temporal_telemetry_prometheus` is an opt-in wrapper adding a child spec and a `/metrics`
Plug (it bundles no HTTP server).

Histogram boundaries and the `worker_type` / `poller_type` tag values are transcribed from
`sdk-core` and pinned by tests, because none of those fail loudly when they disagree — they just
make this SDK's dashboards quietly incomparable with another SDK's.

**Client-side Nexus API**, typed client errors with `grpc-status-details-bin` decoding, decoded
`describe`/`list`/`count` results, cloud callable API keys, and the workflow introspection queries
(`__stack_trace`, `__enhanced_stack_trace`, `__temporal_workflow_metadata`) that populate the
Temporal UI's call-stack tab.

**External storage for large payloads.** `Temporal.Common.ExternalStorage`, configured as
`:external_storage` on a connection, stores payloads above a size threshold through a
`Temporal.Common.ExternalStorage.Driver` and leaves a reference in Event History, in the
`ExternalStorageReference` format the other SDKs write. File-system and in-memory drivers are
bundled; there is no S3 or GCS driver yet.

**Worker and server coordination.** A Worker now describes its Namespace once after starting and:

* sends `RecordWorkerHeartbeat` on `:worker_heartbeat_interval` when the Namespace accepts
  heartbeats, and `ShutdownWorker` when it stops;
* fails a Workflow Task or Activity whose completion exceeds the Namespace's payload size limit
  with a `PAYLOADS_TOO_LARGE` cause, instead of sending a request the server would reject
  (`disable_payload_error_limit: true` to opt out);
* enrols in poller autoscaling when the Namespace asks Workers to by default and no poller option
  was set, and reports its poller target on every poll;
* sets `resource_id` on task completions, failures and heartbeats;
* sends a Workflow Task completion too large for one gRPC message as several pages, where the
  Namespace allows it;
* polls the server's Worker-commands queue, where the Namespace has one, so a running Activity can
  be cancelled without waiting for its next heartbeat.

Every RPC now carries the `temporal-resource-id` header the API defines.

The OpenTelemetry interceptor can encode its own trace header with the client's payload codecs
(`config :temporal_interceptors_opentelemetry, encode_client_headers: true`).

**`codec_headers: true`** on a Worker runs the payload codecs over headers a Workflow emits and
decodes headers arriving at Workflows and Activities.

**From Workflow code:** `Temporal.Workflow.signal_with_start/5`, and `:versioning_override` on
`start_child/3` (also on client starts), accepting `:auto_upgrade`, `{:pinned, ...}` and
`{:one_time, ...}`.

**Nexus:** operations backed by a Workflow Update (`operation "name", update: ...`), operation
tokens for standalone Activities and Updates, completion callbacks for standalone operations
(`Temporal.Nexus.Completion`), and handlers now convert an operation's payloads under its
endpoint, service and operation name, matching what callers already did.

**Client:** eager start for standalone Activities (`request_eager_execution: true`),
`Temporal.Client.TimeSkipping` with `WorkflowHandle.poll_time_skipping/3` and
`ScheduleHandle.set_time_skipping/3`, Namespace soft delete and restore on
`Temporal.Client.Operator`, and `Temporal.Cloud.Projects` and `Temporal.Cloud.CallerRateLimits`
with move-to-project on Namespaces and Nexus Endpoints.

**Cross-SDK wire fixtures** (`apps/temporal_common/test/fixtures/cross_sdk/`) generated from the
TypeScript SDK by `scripts/gen_cross_sdk_fixtures.mjs`, with tests asserting this SDK both reads
what TypeScript writes and writes what TypeScript reads. Round-tripping against ourselves — which
is what the suite did before — cannot detect a wire-format error, and had already let two ship.

### Changed

Six entries here change behaviour for code already running against `main`.

**Temporal protobuf types are now generated in this repository** instead of taken from the
`temporalio` and `temporalio_cloud` Hex packages. `apps/temporal_proto` contains both the server and
Cloud Operations APIs, generated by `scripts/gen_protos.sh` from pinned
[`temporalio/api` v1.64.3](https://github.com/temporalio/api) and
[`temporalio/api-cloud` v0.27.0](https://github.com/temporalio/api-cloud) tags.

The namespaces remain `Temporal.Api.*` and `Temporal.Api.Cloud.*`, with three changes from the newer
upstream APIs:

* `Temporal.Api.Workflow.V1.TimeSkippingConfig` moved to `Temporal.Api.Common.V1.TimeSkippingConfig`.
* `Temporal.Client.ActivityHandle.unpause/2` now ignores `:reset_attempts` and `:reset_heartbeat`.
  Upstream [dropped both fields](https://github.com/temporalio/api/pull/846) from the unpause
  request; call `reset/2` to reset attempts or heartbeats.
* `Temporal.Client.ActivityHandle.reset/2` takes `:reset_heartbeat` (default `false`), which
  upstream [added back](https://github.com/temporalio/api/pull/848) as an opt-in field.

`ActivityHandle.unpause/2`, `reset/2`, and `update_options/4` now send a `request_id`, generated
unless `:request_id` is given, so the server can deduplicate a retried call.

The end-to-end suite now runs against **Temporal CLI v1.10.1** (Server 1.32.2) and
**`temporal-test-server` v1.41.1**. Server 1.32 implements Standalone Nexus Operations and turns
Activity eager execution on by default.

A few live tests cover features no stable server implements yet, and run against a second pinned
build, the prerelease CLI `v1.9.4-time-skipping` (`TEMPORAL_CLI_PREVIEW_VERSION` to override).

The SDK now requires **`grpc ~> 1.0`** and **`protobuf ~> 0.17`**. Because gRPC 1.0 makes transport
adapters optional, `temporal_client` and `temporal_cloud` now depend on the default `gun` adapter
explicitly.

**Serialization context is now derived per operation.** The rule, written down in
`Temporal.Workflow.Codec`: *a serialization context identifies the payload's **writer**, not its
reader.*

⚠️ **If your `PayloadCodec` keys on anything beyond namespace — an encryption key per workflow
type, say — it will now select a different key, and payloads written before this change will not
decrypt.** Handle both derivations during a rollover window.

This is unavoidable rather than desirable: the previous behaviour encoded under one context and
decoded under another, so an identity-keyed codec was already broken, in a way that surfaced as a
decrypt error rather than as anything actionable.

**`encode_common_attributes` is now opt-in and off by default**, matching TypeScript. It
previously enabled itself whenever *any* codec was configured, so adding a codec for compression
silently replaced every failure message with `"Encoded failure"` — a large observability
regression nobody asked for. Restore the old behaviour with:

```elixir
config :temporal_common, :encode_common_attributes, true
```

Decoding is unconditional either way, so failures written under the old behaviour still decode.

**Metric tags are trimmed to the standard set.** `workflow_id`, `run_id`, `activity_id`,
`attempt`, and `task_token` no longer reach metric tags — they are unbounded, and one series per
workflow execution is how a metrics backend falls over. They remain on **log** metadata, which is
where they were always useful; only the metrics path changed. Restore with:

```elixir
config :temporal_common, :metric_tags, :legacy
```

**Search-attribute deletes no longer carry a `type`.** A delete is now a null payload with no
`type` metadata, which is what Go and TypeScript emit and what the server keys removal on — with a
type present the server ignores the delete and the attribute stays. Decoding accepts both the
`binary/null` and `json/plain` null forms. This also fixes a `FunctionClauseError` on
`datetime(nil)`.

**`sink/1` is documented as at-most-once, not exactly-once.** It may re-run if the Workflow Task
that first executed it recorded no command afterwards. This is a consequence of making
`replaying?/0` positional rather than per-task, and it is a deliberate trade: previously a sink
placed after the first block point **never ran at all**, ever. A duplicate in a narrow window
beats silent total failure. Use `side_effect/1` where exactly-once matters.

**Headers no longer use the configured data converter.** They now encode as `json/plain` wherever
JSON is lossless, and fall back to the native encoding only for values JSON would mangle (atoms,
tuples, structs). Previously a header field was converted with the connection's converter, so under
this SDK's `ErlangTerm` default every header — including the `_tracer-data` carrier — went out as
`binary/erlang-term`, and **no other SDK could read an Elixir Worker's trace context**. That
silently defeated distributed tracing across a polyglot deployment. Decoding accepts both forms, so
headers already in flight keep working.

**Failures decoded from another SDK now re-encode byte-for-byte.** They carry the proto they were
decoded from. Previously a foreign failure passing through an Elixir Workflow was rebuilt from
scratch — stack trace erased, `source` rewritten to `"ElixirSDK"`, and `json/plain` details
re-encoded as Erlang terms, leaving them unreadable to the peer that raised them. If your code
*edits* a decoded failure's fields and expects the change on the wire, build a new error instead.

**Unknown activity types now fail retryably** (`NotFoundError`), matching TypeScript. Previously
an activity that landed on an old worker mid-rolling-deploy was permanently failed instead of
being retried onto a new one.

### Fixed

**`NexusOperationHandle.result/2` crashed against a real server.** It read `result` and `failure`
as fields of the poll response, but they are members of its `outcome` oneof. No released server
implemented the RPC, and the unit tests mocked the wrong shape. `wait_stage: :started` now returns
`{:ok, :started}` for an operation that has started but not finished, instead of polling again.

Beyond the above, this release closes a layer of features that existed, compiled, and passed their
own tests but did not work because nothing on a production path reached them — poller autoscaling
reporting to a scaler that was never wired in, plugin lifecycle hooks with no production caller,
slot-supplier context fabricated at every site, time skipping not connected to the test
environment's client, and `Temporal.Activity.Context.cancellation_details/0` returning `nil` for
every server-requested cancellation. Nexus interoperability was fixed across the board: the
operation token format was incompatible in both directions, trace propagation raised
`Protocol.UndefinedError` whenever OpenTelemetry was enabled, request links were attached with the
wrong proto type, and handler errors were all retryable regardless of cause.

Local Activity retries that exceed the Workflow Task budget now yield to a timer and resume,
rather than sleeping inside the task until the server times it out — which re-ran every local
Activity in that task from attempt 1, including ones that had already succeeded.

### Known limitations

Documented where they bite rather than left to be discovered:

- **No Workflow Task heartbeating while local Activities run.** Other SDKs' cores complete the
  task and force a new one to extend the deadline; this SDK re-executes workflows top-down and has
  no suspended stack to carry an in-flight local Activity across a task boundary. The local-retry
  threshold is therefore clamped by the remaining task budget rather than trusting the 60 s
  default, and a single long attempt can still time a task out.
- **Stack traces are best-effort.** Tail-call elimination and the emulator's backtrace depth mean
  `__stack_trace` reports the block reason reliably but not always the full frame list.
- **No V8-style sandbox.** Determinism is enforced by convention and replay testing, matching the
  .NET SDK's position. See `docs/determinism.md`.
- The standard `temporal_*` metric set is complete: all 45 metrics sdk-core defines, with names,
  types, tag sets and histogram boundaries verified against sdk-core rather than against
  ourselves.

Known **defects** in shipped features — as opposed to features that are simply absent — are
tracked in [`docs/typescript_sdk_comparison_4.md`](docs/typescript_sdk_comparison_4.md), which
records a seven-agent independent re-verification of this branch. Read it before relying on
resource-based slot tuning, long-running local Activities, or the Workflow introspection queries.
