# Temporal Elixir SDK

A native, idiomatic Elixir SDK for [Temporal](https://temporal.io/). It communicates with the
Temporal service directly over gRPC and uses OTP for worker supervision and task concurrency. It
does **not** delegate to the Erlang SDK in the parent repository, use a NIF, or wrap Temporal Core.

The repository is an Elixir umbrella organized around the same boundaries as the Temporal
TypeScript SDK rather than around the parent Erlang repository:

| Elixir application | TypeScript SDK analogue | Responsibility |
| --- | --- | --- |
| `temporal` | `temporalio` | Public facade |
| `temporal_common` | `@temporalio/common` | Converters, codecs, failures, retries, search attributes, interceptors |
| `temporal_proto` | `@temporalio/proto` | Generated Temporal API protobuf types |
| `temporal_client` | `@temporalio/client` | Workflow, Update, Schedule, Activity, batch, task queue, and operator clients |
| `temporal_activity` | `@temporalio/activity` | Activity definitions and execution context |
| `temporal_workflow` | `@temporalio/workflow` | Deterministic Workflow runtime and Workflow APIs |
| `temporal_worker` | `@temporalio/worker` | Polling, execution, replay, slots, rate limits, and supervision |
| `temporal_testing` | `@temporalio/testing` | Mock Activities plus CLI, Docker, and time-skipping Workflow environments |
| `temporal_interceptors_opentelemetry` | `@temporalio/interceptors-opentelemetry` | Tracing interceptor |
| `temporal_nexus` | `@temporalio/nexus` | Nexus handlers and operations |
| `temporal_cloud` | `@temporalio/cloud` | Cloud Operations client |
| `temporal_test` | `@temporalio/test` | Internal integration and sandbox tests |

See [Architecture](docs/architecture.md) and [Capabilities and known limits](docs/capabilities.md).

## Requirements

- Elixir 1.17 or newer
- OTP 27 or newer
- A Temporal service for production use
- Nothing extra for end-to-end tests — `mix test` downloads the Temporal server it needs
- Docker, only for the opt-in sandbox tests

The checked-in `.tool-versions` uses Elixir 1.19/OTP 28.

## Setup

```bash
cd temporal_elixir_sdk
mix setup
mix check
```

## Payload conversion

The default `Temporal.Common.DataConverter.ErlangTerm` converter preserves Elixir values such as
atoms, tuples, structs, binaries, and maps with non-string keys. This SDK prioritizes native Elixir
to Elixir communication over polyglot payload compatibility.

For Workflows that exchange payloads with another Temporal SDK, opt in to the standard JSON
converter on every participating client and Worker connection:

```elixir
Temporal.Client.connect(data_converter: Temporal.Common.DataConverter.JSON)
```

Search Attributes remain JSON-encoded because the Temporal service must index them.

## Define an Activity

```elixir
defmodule GreetingActivity do
  use Temporal.Activity, name: "greeting"

  @impl true
  def execute([name]) do
    "Hello, #{name}!"
  end
end
```

For long-running Activities, configure `heartbeat_timeout` when scheduling and call
`Temporal.Activity.heartbeat/1` with the latest progress. Real Workers send the first heartbeat
immediately, coalesce rapid later calls, and flush the latest pending details before execution
cleanup. `Temporal.Activity.Context.cancellation_requested?/0`, `activity_paused?/0`, and `sleep/1`
observe status returned by delivered heartbeats. Workers also accept a capped
`heartbeat_throttle_interval` duration override, primarily for deterministic tests.

## Define a Workflow

Workflow code reads top-to-bottom. Calls to Activities, timers, Child Workflows, Signals, Queries,
and Updates are reconstructed from Event History during replay.

```elixir
defmodule GreetingWorkflow do
  use Temporal.Workflow, name: "greeting-workflow"

  @impl true
  def execute([name]) do
    Temporal.Workflow.execute_activity(GreetingActivity, [name],
      start_to_close_timeout: {10, :second},
      retry_policy: [maximum_attempts: 3]
    )
  end
end
```

Workflow code must remain deterministic. Use `Temporal.Workflow.now/0`, `uuid4/0`, `random/0`,
`side_effect/1`, and `patched?/1` instead of their nondeterministic standard-library equivalents.

Local Activities run in the Worker that owns the Workflow Task, recording a marker rather than
scheduling Activity Tasks: `Temporal.Workflow.start_local_activity/3` and
`execute_local_activity/3`. They suit short, low-latency work — retries whose backoff outgrows the
Workflow Task budget yield to a timer and resume on a later Task. A single *attempt* is still
bounded by the Task, so keep `start_to_close_timeout` well under it and use `start_activity/3` for
anything long-running. See `docs/capabilities.md` for the retry, slot, and heartbeat details.

## Run a Worker

```elixir
{:ok, client} = Temporal.Client.connect(target: "localhost:7233", namespace: "default")

{:ok, worker} =
  Temporal.Worker.start_link(
    connection: client.connection,
    task_queue: "greetings",
    workflows: [GreetingWorkflow],
    activities: [GreetingActivity],
    workflow_pollers: 2,
    activity_pollers: 2,
    max_concurrent_workflow_tasks: 100,
    max_concurrent_activities: 100
  )
```

In an application supervision tree, use `Temporal.Worker.start_child/1` or provide an equivalent
child specification.

Workflow stickiness is enabled by default. Each Worker polls a Worker-specific sticky queue and
keeps up to 1,000 compact Workflow history indexes in an LRU cache. Tune this with
`max_cached_workflows`, `sticky_workflow_pollers`, and
`sticky_queue_schedule_to_start_timeout`. Set `max_cached_workflows: 0` or
`sticky_execution: false` to disable it. Cache misses always rebuild from durable Event History.

## Start and await a Workflow

```elixir
workflow_client = Temporal.Client.workflow(client)

{:ok, handle} =
  Temporal.Client.Workflow.start(workflow_client, GreetingWorkflow, ["Elixir"],
    id: "greeting-123",
    task_queue: "greetings"
  )

{:ok, "Hello, Elixir!"} = Temporal.Client.WorkflowHandle.result(handle)
```

The handle also supports Signals, Queries, Updates, cancellation, termination, reset, describe,
history retrieval, and deletion.

## Signals, Queries, and Updates

```elixir
def execute(_args) do
  Temporal.Workflow.put_state(0)

  Temporal.Workflow.set_signal_handler("increment", fn [amount] ->
    Temporal.Workflow.update_state(&(&1 + amount))
  end)

  Temporal.Workflow.set_query_handler("value", fn ->
    Temporal.Workflow.get_state()
  end)

  Temporal.Workflow.set_update_handler("add", fn [amount] ->
    Temporal.Workflow.update_state(&(&1 + amount))
  end,
    validator: fn [amount] -> amount > 0 end
  )

  Temporal.Workflow.condition(fn -> Temporal.Workflow.get_state() >= 10 end)
  Temporal.Workflow.get_state()
end
```

```elixir
{:ok, _} = Temporal.Client.WorkflowHandle.signal(handle, "increment", [2])
{:ok, 2} = Temporal.Client.WorkflowHandle.query(handle, "value")
{:ok, 5} = Temporal.Client.WorkflowHandle.execute_update(handle, "add", [3])
```

## Testing

Use `Temporal.Testing.MockActivityEnvironment` for fast Activity unit tests with no Worker, Docker,
download, or Temporal server:

```elixir
{:ok, environment} = Temporal.Testing.MockActivityEnvironment.create(attempt: 2)

{:ok, "Hello, Elixir!"} =
  Temporal.Testing.MockActivityEnvironment.run(environment, GreetingActivity, ["Elixir"])

:ok = Temporal.Testing.MockActivityEnvironment.stop(environment)
```

The mock environment injects `Temporal.Activity.Context`, captures heartbeats, supports metadata
and heartbeat-detail overrides, and can cancel an Activity running in a `Task`.

Workflow tests remain server-backed so they exercise Temporal's actual event-history and command
semantics. **`mix test` runs them.** A plain run downloads an ephemeral Temporal server on first
use, starts it, and exercises the SDK end to end — there is no separate command to remember and no
way to be quietly not running them.

```bash
mix test              # unit + end-to-end (downloads a server on first run)
mix test.unit         # fast inner loop, no server
mix test.integration  # only the end-to-end tests
mix test.sandbox      # only the Docker-backed tests
mix test.ci           # everything except sandbox; fails if the server is unavailable
```

| Variable | Effect |
| --- | --- |
| `TEMPORAL_INTEGRATION=0` | Skip end-to-end tests |
| `TEMPORAL_SANDBOX=1` | Include Docker-backed sandbox tests in a normal run |
| `TEMPORAL_REQUIRE_INTEGRATION=1` | Fail rather than skip when the server is unavailable |
| `TEMPORAL_CLI_VERSION` | Override the pinned Temporal CLI version (e.g. `v1.10.1`) |
| `TEMPORAL_TEST_SERVER_VERSION` | Override the pinned test-server version (e.g. `v1.41.1`) |
| `TEMPORAL_CLI_PREVIEW_VERSION` | Override the prerelease CLI used by tests for features no stable server implements yet |

Both binary versions are pinned to constants in `Temporal.Testing.Downloader`, so a suite that runs
on every commit does not change what it tests against because an unrelated release happened. Bump
them deliberately. Versions are `v`-prefixed; `default` and `latest` are also accepted and are the
only values subject to the 7-day cache expiry, since a pinned version is immutable.

Sandbox tests stay opt-in because they need Docker. End-to-end tests need only a downloadable
binary, so they are on by default. If that binary cannot be fetched — offline, blocked egress — the
end-to-end tests are skipped with a message naming the reason; they never silently pass. CI should
set `TEMPORAL_REQUIRE_INTEGRATION=1` (as `mix test.ci` does) so that skip cannot become permanent.

`Temporal.Testing.TestWorkflowEnvironment` supports:

- `create_sandbox/1` — official Docker image;
- `create_local/1` — installed or automatically downloaded Temporal CLI;
- `create_time_skipping/1` — automatically downloaded Temporal test server;
- `create_from_existing_server/1` — an already running service;
- server-time sleep/current-time helpers and automatic teardown.

The committed integration suite covers Workflow and Activity execution, standalone Activities,
timers, Child Workflows, Signals, Queries, Updates, cancellation, sticky-cache eviction, and result
following. Unit tests also cover payload/failure conversion, codecs, replay determinism, protocol
messages, executors, cache/history boundaries, and worker slots.

Run unified umbrella coverage so integration execution is attributed to all SDK applications:

```bash
mix coverage
COVERAGE_THRESHOLD=60 mix coverage
COVERAGE_APP_THRESHOLDS='temporal_worker=75,temporal_workflow=69' mix coverage
```

End-to-end tests are included by default, so coverage now reflects them without an extra flag.

`COVERAGE_APP_THRESHOLDS` accepts comma-separated `application=percentage` gates and can be combined
with the overall threshold. Set `COVERAGE_MODULES=1` to print the per-module breakdown.

## Low-level API coverage

`Temporal.Client.Service.rpc/5` can invoke every RPC in the generated WorkflowService and
OperatorService immediately, including APIs newer than a high-level wrapper. This is the escape
hatch used for advanced schedules, deployments, worker versioning, batch operations, Nexus,
standalone executions, and server administration.

## License

MIT. The Temporal API protobuf definitions and upstream dependencies retain their own licenses.
