# TemporalTelemetryPrometheus

Opt-in Prometheus wiring for the standard Temporal metric set.

```elixir
children = [
  Temporal.Telemetry.Prometheus
]

# in your router
forward "/metrics", to: Temporal.Telemetry.Prometheus.Plug
```

No HTTP server is bundled — mount the Plug into the endpoint your application already runs, or call
`Temporal.Telemetry.Prometheus.scrape/1` yourself.

See `Temporal.Telemetry.Prometheus`.
