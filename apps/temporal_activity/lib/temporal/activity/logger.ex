defmodule Temporal.Activity.Logger do
  @moduledoc """
  Logging from Activity code, auto-tagged with the execution it came from.

  An untagged log line from an Activity is nearly useless: hundreds of executions of the same
  Activity produce identical messages, and finding the one that failed means correlating by
  timestamp. Every entry here carries the Activity, Workflow, run, and attempt.

      Temporal.Activity.Logger.info("charging card", amount: 500)

  Unlike the Workflow-side equivalent there is no replay suppression, because Activities run
  exactly once — that difference is why the two are separate modules rather than one.
  """

  require Logger

  @levels [:debug, :info, :warning, :error]

  for level <- @levels do
    @doc "Logs at #{level}, tagged with the current Activity."
    def unquote(level)(message, metadata \\ []) do
      Logger.log(unquote(level), message, tags() ++ metadata)
    end
  end

  @doc """
  The tags added to every entry.

  Routed through the `:log_attributes` interception stage, so an interceptor can attach an
  attribute -- a tenant, a correlation id -- to every line the Activity logs.
  """
  @spec tags() :: keyword()
  def tags, do: Temporal.Activity.Context.attributes(:log_attributes, base_tags())

  @doc """
  The tags before interception.

  `Temporal.Activity.Metrics` starts from `base_metric_tags/0`, a narrower set, and runs it through
  `:metric_tags` -- so the two stages stay independent, and adding a log attribute cannot silently
  change metric cardinality.
  """
  @spec base_tags() :: keyword()
  def base_tags do
    context = Temporal.Activity.Context.current!()

    [
      temporal_activity_id: context.activity_id,
      temporal_activity_type: context.activity_type,
      temporal_workflow_id: context.workflow_id,
      temporal_run_id: context.run_id,
      temporal_attempt: context.attempt,
      temporal_task_queue: context.task_queue,
      temporal_namespace: context.namespace
    ]
  end

  @doc """
  The subset of `base_tags/0` that is safe to put on a metric.

  The Activity ID, Workflow ID, run ID and attempt are dropped. They are exactly what makes a log
  line findable and exactly what makes a metric unusable: one time series per Workflow Execution is
  how a Prometheus server dies. Nothing is lost — the same identifiers are still on every log line
  and on the `[:temporal, :activity, :execute]` span.

  `config :temporal_common, :metric_tags, :legacy` restores the old behaviour, where the metric
  tags were the log tags.
  """
  @spec base_metric_tags() :: keyword()
  def base_metric_tags do
    case Temporal.Common.Telemetry.metric_tags_mode() do
      :legacy ->
        base_tags()

      :standard ->
        context = Temporal.Activity.Context.current!()

        [
          temporal_activity_type: context.activity_type,
          temporal_workflow_type: context.workflow_type,
          temporal_task_queue: context.task_queue,
          temporal_namespace: context.namespace
        ]
    end
  end
end
