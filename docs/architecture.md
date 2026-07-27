# Architecture

## Package boundaries

The umbrella follows the dependency direction used by the TypeScript SDK:

```text
temporal_proto
      |
temporal_common
      |
      +---------------- temporal_client ---------------- temporal_cloud
      |                       |
temporal_workflow      temporal_activity      temporal_nexus
      \                       |                    /
       +---------------- temporal_worker --------+
                              |
                       temporal_testing
```

Protocol structs are isolated from SDK policy. Common conversion code is shared by clients and
runtime packages. Workflow authoring does not depend on the worker implementation. The Worker is
the integration layer that polls the service and drives Activity, Workflow, and Nexus executors.

## Client transport

`Temporal.Client.Connection` owns a `GRPC.Channel` and immutable SDK configuration:

- namespace and identity;
- API key and TLS configuration;
- payload converter and payload codec chain;
- client interceptors;
- normal and long-poll timeouts.

Connections are safe to share between Worker pollers and clients. `Temporal.Client.Service` is a
single generic RPC dispatcher over generated WorkflowService and OperatorService stubs. High-level
clients only construct typed protobuf requests and decode results.

## Workflow execution and replay

The Workflow Worker re-executes the Workflow from its entry point for every Workflow Task.
Workflow APIs generate deterministic identifiers and compare each generated command signature with
command-producing history events. Sticky execution avoids retransferring and re-indexing the full
history: the Worker incrementally updates a compact history index when the next event is contiguous
with the cached Workflow Task boundary.

The runtime indexes:

- Activity, timer, Child Workflow, Nexus, and external-Workflow lifecycles;
- Signals and cancellation requests;
- markers used for side effects, patching, time, random values, and UUIDs;
- Workflow Update admitted, accepted, rejected, and completed events;
- workflow start metadata and task replay boundaries.

A command mismatch raises `Temporal.Failure.DeterminismError`. Newly generated commands are returned
in `RespondWorkflowTaskCompleted`. User exceptions fail the Workflow Task; explicit
`fail_workflow/1` produces a Workflow failure command.

The sticky cache is a bounded LRU and never forms part of correctness. A cache miss, an unexpected
history boundary, a failed Workflow Task, a reset requested by the server, or a Worker restart
causes the Worker to fetch all pages of durable Event History and rebuild the index. Completed
Workflow Executions are removed immediately. Set `max_cached_workflows: 0` or
`sticky_execution: false` to disable stickiness; `sticky_queue_schedule_to_start_timeout` controls
how quickly the server falls back to the normal queue if this Worker is unavailable.

## Updates

Incoming `temporal.api.update.v1.Request` protocol messages are decoded from `Any`. The runtime runs
validators, emits Acceptance or Rejection messages, executes handlers, and emits Response outcomes.
Each outgoing protocol message has a matching `COMMAND_TYPE_PROTOCOL_MESSAGE`. Accepted and
completed Update history is replayed to rebuild Workflow state. Update validators and Query handlers
run in a read-only context. Calling an API that mutates Workflow state or emits a command rejects the
Update or fails the Query without affecting Workflow execution.

## Worker supervision

A Worker is a `Supervisor` containing:

- one execution `Task.Supervisor`;
- a bounded Workflow index cache plus normal and Worker-specific sticky Workflow pollers;
- separate concurrency slot suppliers for Workflow, Activity, and Nexus tasks;
- separate rate limiters;
- independently supervised long-polling `GenServer`s.

Pollers acquire capacity before polling, start an execution task, and immediately return to polling
when more capacity exists. Poll failures use bounded exponential backoff. All execution responses
are sent directly over the shared connection.

This structure uses OTP supervision rather than copying the parent Erlang SDK's cluster/node/scope
layout.

## Activity execution

An Activity runs in a supervised Task with a process-local `Temporal.Activity.Context`. The context
contains attempt, deadline, Workflow metadata, heartbeat details, and cancellation state. Returning
a value completes the task; raising reports a converted Failure; `do_not_complete_on_return/0`
enables asynchronous completion.

Real Worker executions start an unlinked, execution-local heartbeat manager that monitors the
Activity process. The first heartbeat is sent immediately. Later calls update local details
immediately but retain only the latest pending details. Pending details are delivered after
`min(60_000 ms, max(1 ms, floor(heartbeat_timeout_ms * 0.8)))`; a missing or zero heartbeat timeout
uses 60 seconds. The Worker option `heartbeat_throttle_interval` accepts the usual duration forms,
overrides the derived interval, and remains capped at 60 seconds. Its primary use is deterministic
tests and unusually short heartbeat windows.

The manager forwards cancellation and pause responses to the Activity process, and the context
refreshes them from `cancellation_requested?/0`, `activity_paused?/0`, and `sleep/1`. Transient gRPC
statuses 4, 13, and 14 retain the latest details and retry after 100 milliseconds, doubling to at
most one second and never exceeding the normal throttle interval or Activity deadline. Transient
failures are not exposed to Activity code. A nonretryable first-send failure remains synchronous; an
asynchronous nonretryable failure may be raised by the next status-aware Activity API and is logged
during cleanup or owner death if Context never observes it.

Before context cleanup, the executor attempts to flush the final pending details and stops the
manager. A final-flush error is intentionally ignored so it cannot replace an Activity result or a
cancellation the Activity handled. If that final attempt fails, the latest details remain local and
cannot be observed by the service. An RPC already in flight when an owner is killed cannot be
retracted, but owner monitoring prevents later scheduled sends.

A manually attached context without a manager retains direct synchronous server heartbeats. The mock
Activity environment retains synchronous `heartbeat_handler` calls for every application heartbeat;
mock heartbeats are never coalesced.

## Nexus execution

A Nexus service implements `execute/3` and may optionally implement `cancel/3`. Start handlers receive
request headers, callback URL and headers, links, scheduled time, and server capabilities through
`Temporal.Nexus.Context`. Cancellation is dispatched by service and operation token to the registered
service callback. The older Worker-level `nexus_cancel_handler` remains a fallback for unregistered
services. Handler exceptions and explicit cancellation errors fail the Nexus task so the service can
apply its retry policy.

## Testing

`Temporal.Testing.MockActivityEnvironment` provides serverless Activity unit tests. It installs a
real process-local Activity context, captures heartbeats, exposes metadata overrides, and injects
cancellation into a running Activity.

Workflow tests deliberately remain server-backed so they validate event-history and command
semantics. `Temporal.Testing.TestWorkflowEnvironment` owns the test server and client lifecycle. The
downloader uses the same `https://temporal.download/{artifact}/{version}` discovery endpoint used by
Temporal Core SDKs. Docker sandbox tests use the official `temporalio/temporal` CLI image.
Time-skipping uses the experimental TestService protobuf contract implemented locally in the
testing package.
