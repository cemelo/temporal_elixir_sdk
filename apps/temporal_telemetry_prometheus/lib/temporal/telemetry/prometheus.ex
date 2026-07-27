defmodule Temporal.Telemetry.Prometheus do
  @moduledoc """
  Wires the standard Temporal metric set into a Prometheus exposition endpoint.

  Opt-in: this application is **not** a dependency of the `:temporal` facade, because a metrics
  backend is a deployment decision and not every deployment uses Prometheus.

      def deps do
        [{:temporal_telemetry_prometheus, "~> 0.1"}]
      end

      children = [
        Temporal.Telemetry.Prometheus,
        # ...
      ]

  Options are passed straight through to `Temporal.Telemetry.definitions/1`, plus `:name` for the
  reporter:

      {Temporal.Telemetry.Prometheus,
       name: :temporal_metrics,
       service_name: "checkout-worker",
       global_tags: %{region: "eu-west-1"}}

  ## No HTTP server

  None is bundled. Your application already runs one, and a second means a second port to secure, a
  second supervision tree to shut down and a hard dependency on one web stack. Mount
  `Temporal.Telemetry.Prometheus.Plug` wherever you want `/metrics` to live, or call `scrape/1`
  yourself.

      forward "/metrics", to: Temporal.Telemetry.Prometheus.Plug

  ## Buckets

  `TelemetryMetricsPrometheus.Core` requires explicit boundaries for every histogram;
  `Temporal.Telemetry.definitions/1` supplies them. Override with its `:buckets` option, keyed by
  the unprefixed metric name.
  """

  @default_name :temporal_metrics

  @doc """
  A child spec starting `TelemetryMetricsPrometheus.Core` with this SDK's metric set.
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(options \\ []) do
    {name, options} = Keyword.pop(options, :name, @default_name)
    # Register before Workers can emit startup metrics.
    {start_async, definition_options} = Keyword.pop(options, :start_async, false)

    %{
      id: {__MODULE__, name},
      start:
        {TelemetryMetricsPrometheus.Core, :start_link,
         [
           [
             name: name,
             start_async: start_async,
             metrics: Temporal.Telemetry.definitions(definition_options)
           ]
         ]},
      type: :worker
    }
  end

  @doc "The current Prometheus exposition text."
  @spec scrape(atom()) :: String.t()
  def scrape(name \\ @default_name), do: TelemetryMetricsPrometheus.Core.scrape(name)

  @doc false
  @spec default_name() :: atom()
  def default_name, do: @default_name
end
