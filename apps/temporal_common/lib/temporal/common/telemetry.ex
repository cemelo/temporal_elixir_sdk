defmodule Temporal.Common.Telemetry do
  @moduledoc """
  Canonical `:telemetry` events emitted by clients and workers.

  Every event this SDK emits is prefixed `[:temporal | ...]`. The events are *semantic* — one event
  per thing that happened, carrying rich metadata — rather than one event per metric. The standard
  `temporal_*` metric set is derived from them by `Temporal.Telemetry.definitions/1`, which projects
  the metadata down to a small closed tag set at the reporter boundary.

  That split is deliberate: the span metadata stays as rich as it has always been (so the
  OpenTelemetry interceptor and any custom handler keep seeing Workflow IDs, run IDs and attempts),
  while the metrics never see them.

  ## Metric tag cardinality

  `Temporal.Activity.Metrics` and `Temporal.Workflow.Metrics` used to tag every user metric with the
  Workflow ID, run ID, Activity ID and attempt. Those are unbounded, and a time series per Workflow
  Execution will take down a Prometheus server. Since this change their metric metadata carries only
  the bounded identifiers (namespace, Task Queue, Workflow/Activity type). Logging is untouched.

  Set

      config :temporal_common, :metric_tags, :legacy

  to restore the old, unbounded metadata. The default is `:standard`.
  """

  @prefix [:temporal]

  @doc """
  Wraps `fun` in a `:telemetry` span, deriving the stop metadata from the result.

  The default projection reports `%{status:, reason:}`. Use `span/4` when the stop event needs to
  carry something else — an outcome, a bounded failure reason — since a metric cannot recover it
  from `:reason` without exploding its cardinality on the exception message.
  """
  @spec span([atom()], map(), (-> result)) :: result when result: var
  def span(event, metadata, fun), do: span(event, metadata, fun, &result_metadata/1)

  @doc """
  `span/3` with a caller-supplied result-metadata function.

  `result_metadata_fun` receives the result of `fun` and returns a map merged over the start
  metadata on the `:stop` event.
  """
  @spec span([atom()], map(), (-> result), (result -> map())) :: result when result: var
  def span(event, metadata, fun, result_metadata_fun) do
    :telemetry.span(@prefix ++ event, metadata, fn ->
      result = fun.()
      # `:telemetry.span/3` does not carry start metadata into the stop event.
      {result, Map.merge(metadata, result_metadata_fun.(result))}
    end)
  end

  @spec execute([atom()], map(), map()) :: :ok
  def execute(event, measurements \\ %{}, metadata \\ %{}) do
    :telemetry.execute(@prefix ++ event, measurements, metadata)
  end

  @doc """
  Whether the SDK's own metric metadata is the bounded set (`:standard`) or the old one
  (`:legacy`).

  See the moduledoc. Read at emit time rather than compile time so it can be flipped in a release
  without recompiling the SDK.
  """
  @spec metric_tags_mode() :: :standard | :legacy
  def metric_tags_mode do
    case Application.get_env(:temporal_common, :metric_tags, :standard) do
      :legacy -> :legacy
      _standard -> :standard
    end
  end

  @doc "The default span result projection, exposed so `span/4` callers can extend it."
  @spec result_metadata(term()) :: map()
  def result_metadata({:ok, _}), do: %{status: :ok}
  def result_metadata({:error, reason}), do: %{status: :error, reason: reason}
  def result_metadata(_), do: %{status: :ok}
end
