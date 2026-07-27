defmodule Temporal.Workflow.Logger do
  @moduledoc """
  Logging from Workflow code that does not repeat itself on replay.

  A raw `Logger` call in Workflow code re-emits on every Workflow Task, because replay re-executes
  the code from the top. A Workflow with a long history floods the logs with duplicates of lines
  that were written weeks ago, and the duplicates carry no timestamp distinguishing them from the
  original — which makes the log actively misleading, not merely noisy.

  This suppresses emission while replaying and tags every entry with the execution it came from.

      Temporal.Workflow.Logger.info("order approved", order_id: id)

  Suppression rather than deduplication, matching what the OpenTelemetry interceptor already does
  for spans, so there is one rule across every observability surface in the SDK.
  """

  require Logger

  @levels [:debug, :info, :warning, :error]

  # Queries and Update validators are live even in a read-only context.
  for level <- @levels do
    @doc "Logs at #{level} unless history events are being re-applied."
    def unquote(level)(message, metadata \\ []) do
      unless Temporal.Workflow.Runtime.replaying_history_events?() do
        Logger.log(unquote(level), message, tags() ++ metadata)
      end

      :ok
    end
  end

  @doc """
  The tags added to every entry.

  Routed through the `:log_attributes` interception stage, so an interceptor can attach an
  attribute — a tenant, a correlation id — to every line the Workflow logs.
  """
  @spec tags() :: keyword()
  def tags, do: Temporal.Workflow.Runtime.attributes(:log_attributes, base_tags())

  @doc """
  The tags before interception.

  `Temporal.Workflow.Metrics` starts from `base_metric_tags/0`, a narrower set, and runs it through
  `:metric_tags` — so the two stages stay independent, and adding a log attribute cannot silently
  change metric cardinality.
  """
  @spec base_tags() :: keyword()
  def base_tags do
    info = Temporal.Workflow.Runtime.info()

    [
      temporal_workflow_id: Map.get(info, :workflow_id),
      temporal_run_id: Map.get(info, :run_id),
      temporal_workflow_type: Map.get(info, :workflow_type),
      temporal_task_queue: Map.get(info, :task_queue),
      temporal_attempt: Map.get(info, :attempt)
    ]
  end

  @doc """
  The subset of `base_tags/0` that is safe to put on a metric, plus the Namespace.

  The Workflow ID, run ID and attempt are dropped: they are unbounded, and one time series per
  Workflow Execution is how a metrics backend dies. The Namespace was *missing* from the old set,
  which made two Namespaces on one Worker indistinguishable — it is added here.

  `config :temporal_common, :metric_tags, :legacy` restores the old behaviour exactly, Namespace
  included in the omission.
  """
  @spec base_metric_tags() :: keyword()
  def base_metric_tags do
    case Temporal.Common.Telemetry.metric_tags_mode() do
      :legacy ->
        base_tags()

      :standard ->
        info = Temporal.Workflow.Runtime.info()

        [
          temporal_workflow_type: Map.get(info, :workflow_type),
          temporal_task_queue: Map.get(info, :task_queue),
          temporal_namespace: Map.get(info, :namespace)
        ]
    end
  end
end
