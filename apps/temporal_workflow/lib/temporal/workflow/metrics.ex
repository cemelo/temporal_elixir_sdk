defmodule Temporal.Workflow.Metrics do
  @moduledoc """
  Metrics from Workflow code, suppressed on replay.

  Without suppression a counter would be incremented again for every replay of the task that first
  emitted it, so the number would climb with history length rather than with business events.

      Temporal.Workflow.Metrics.counter("orders.approved")

  > #### Metric metadata changed {: .warning}
  >
  > These events used to carry the Workflow ID, run ID and attempt, copied from
  > `Temporal.Workflow.Logger.base_tags/0`, and to omit the Namespace entirely. The metadata is now
  > `Temporal.Workflow.Logger.base_metric_tags/0`: Namespace, Task Queue and Workflow type. Logging
  > is unchanged, and the `[:temporal, :workflow, :task]` span still carries every identifier.
  >
  > Set `config :temporal_common, :metric_tags, :legacy` to keep the old metadata.
  """

  alias Temporal.Common.Telemetry

  @doc "Emits a counter increment unless replaying."
  @spec counter(String.t(), number(), keyword()) :: :ok
  def counter(name, value \\ 1, tags \\ []), do: emit(:counter, name, value, tags)

  @doc "Emits a gauge reading unless replaying."
  @spec gauge(String.t(), number(), keyword()) :: :ok
  def gauge(name, value, tags \\ []), do: emit(:gauge, name, value, tags)

  @doc "Emits a histogram observation unless replaying."
  @spec histogram(String.t(), number(), keyword()) :: :ok
  def histogram(name, value, tags \\ []), do: emit(:histogram, name, value, tags)

  defp emit(kind, name, value, tags) do
    unless Temporal.Workflow.Runtime.replaying?() do
      metadata =
        :metric_tags
        |> Temporal.Workflow.Runtime.attributes(Temporal.Workflow.Logger.base_metric_tags())
        |> Keyword.merge(tags)
        |> Keyword.merge(metric: name, kind: kind)
        |> Map.new()

      Telemetry.execute([:workflow, :metric], %{value: value}, metadata)
    end

    :ok
  end
end
