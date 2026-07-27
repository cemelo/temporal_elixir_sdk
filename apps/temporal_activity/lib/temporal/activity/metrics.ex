defmodule Temporal.Activity.Metrics do
  @moduledoc """
  Metrics from Activity code, auto-tagged with the execution they came from.

  Emitted through `Temporal.Common.Telemetry`, so existing `:telemetry` handlers pick them up with
  no new wiring.

      Temporal.Activity.Metrics.counter("payments.charged", 1, currency: "usd")

  As with `Temporal.Activity.Logger`, there is no replay suppression: Activities run once.

  > #### Metric metadata changed {: .warning}
  >
  > These events used to carry the Activity ID, Workflow ID, run ID and attempt, copied from
  > `Temporal.Activity.Logger.base_tags/0`. Each is unbounded, and a metrics backend given one time
  > series per Workflow Execution falls over. The metadata is now
  > `Temporal.Activity.Logger.base_metric_tags/0`: Namespace, Task Queue, Activity type and
  > Workflow type. Logging is unchanged, and the `[:temporal, :activity, :execute]` span still
  > carries every identifier.
  >
  > Set `config :temporal_common, :metric_tags, :legacy` to keep the old metadata.
  """

  alias Temporal.Common.Telemetry

  @doc "Emits a counter increment."
  @spec counter(String.t(), number(), keyword()) :: :ok
  def counter(name, value \\ 1, tags \\ []), do: emit(:counter, name, value, tags)

  @doc "Emits a gauge reading."
  @spec gauge(String.t(), number(), keyword()) :: :ok
  def gauge(name, value, tags \\ []), do: emit(:gauge, name, value, tags)

  @doc "Emits a histogram observation."
  @spec histogram(String.t(), number(), keyword()) :: :ok
  def histogram(name, value, tags \\ []), do: emit(:histogram, name, value, tags)

  defp emit(kind, name, value, tags) do
    metadata =
      :metric_tags
      |> Temporal.Activity.Context.attributes(Temporal.Activity.Logger.base_metric_tags())
      |> Keyword.merge(tags)
      |> Keyword.merge(metric: name, kind: kind)
      |> Map.new()

    Telemetry.execute([:activity, :metric], %{value: value}, metadata)
  end
end
