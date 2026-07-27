# TemporalTelemetry

The standard Temporal metric set — `temporal_request_latency`,
`temporal_worker_task_slots_available`, `temporal_workflow_task_execution_latency`,
`temporal_sticky_cache_size` and the rest — as `Telemetry.Metrics` definitions.

```elixir
children = [
  {TelemetryMetricsPrometheus.Core, metrics: Temporal.Telemetry.definitions()}
]
```

The cross-SDK contract is the metric names, types and tag sets, not the transport. These are plain
`Telemetry.Metrics` structs, so any BEAM reporter consumes them with no SDK code.

See `Temporal.Telemetry` for options, the events the metrics are derived from, and what is
deliberately absent.
