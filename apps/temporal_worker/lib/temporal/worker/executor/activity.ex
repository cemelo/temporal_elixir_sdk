defmodule Temporal.Worker.Executor.Activity do
  @moduledoc false

  alias Temporal.Worker.DeploymentOptions
  alias Temporal.Activity.Executor
  alias Temporal.Client.Connection
  alias Temporal.Common.Metrics, as: CommonMetrics
  alias Temporal.Common.{FailureConverter, Telemetry}
  alias Temporal.Worker.{Metrics, PayloadGuard, RPC}
  alias Temporal.Api.Workflowservice.V1, as: WS

  def execute(task, options) do
    # Lets a command pushed by the server reach whichever process is running this task.
    Temporal.Worker.Commands.track_activity(task.task_token)

    try do
      do_execute(task, options)
    after
      Temporal.Worker.Commands.untrack_activity(task.task_token)
    end
  end

  defp do_execute(task, options) do
    connection = Keyword.fetch!(options, :connection)
    type = task.activity_type.name
    tags = metric_tags(task, connection, options)

    {result, outcome, failure_reason} =
      Telemetry.span(
        [:activity, :execute],
        metadata(task, connection, options),
        fn -> dispatch(type, task, connection, options, tags) end,
        fn {result, outcome, failure_reason} ->
          result
          |> Telemetry.result_metadata()
          |> Map.merge(%{outcome: outcome, failure_reason: failure_reason})
        end
      )

    report(task, tags, result, outcome, failure_reason)
    result
  end

  defp dispatch(type, task, connection, options, tags) do
    case Map.fetch(Keyword.fetch!(options, :activities), type) do
      {:ok, module} ->
        run(module, task, connection, options)

      :error ->
        Metrics.activity_unregistered(tags)
        {fail_unknown(type, task, connection, options), :failed, :unregistered}
    end
  end

  defp report(task, tags, result, outcome, _failure_reason) do
    case result do
      {:error, reason} ->
        Metrics.activity_task_error(tags, CommonMetrics.failure_reason(reason))

      _reported ->
        if outcome == :ok do
          case Metrics.elapsed_native_since(task.scheduled_time) do
            nil -> :ok
            duration -> Metrics.activity_endtoend(tags, duration)
          end
        end
    end

    :ok
  end

  defp run(module, task, connection, options) do
    case Executor.execute(module, task, connection, options) do
      {:ok, result} ->
        complete_or_fail(task, result, connection, options)

      {:async, _task_token} ->
        {:ok, :async, nil}

      {:cancelled, details} ->
        {cancel(task, details, connection, options), :cancelled, nil}

      {:error, {_kind, reason}, stacktrace} ->
        {fail(task, reason, stacktrace, connection, options), :failed,
         CommonMetrics.failure_reason(reason)}
    end
  end

  # Encoding the result can store it externally, and that can fail. The Activity is then failed
  # retryably rather than crashing the task process: a retry gets another chance at the upload,
  # where a crash would leave the task to time out with nothing reported.
  defp complete_or_fail(task, result, connection, options) do
    encoded = Connection.encode(outcome_scoped(connection, task, options), [result])

    case PayloadGuard.check_limits(encoded, options) do
      :ok ->
        {complete(task, encoded, connection, options), :ok, nil}

      {:error, too_large} ->
        # Retryable on purpose: the next attempt may produce a smaller result, and a result the
        # server would reject must not be reported as a success the Workflow never sees.
        {fail(task, too_large, [], connection, options,
           cause: :ACTIVITY_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE
         ), :failed, CommonMetrics.failure_reason(too_large)}
    end
  rescue
    error ->
      if PayloadGuard.storage_error?(error) do
        {fail(task, error, __STACKTRACE__, connection, options,
           cause: :ACTIVITY_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE
         ), :failed, CommonMetrics.failure_reason(error)}
      else
        reraise error, __STACKTRACE__
      end
  end

  defp complete(task, result, connection, options) do
    request = %WS.RespondActivityTaskCompletedRequest{
      task_token: task.task_token,
      resource_id: Temporal.Common.ResourceId.for_activity_task(task),
      result: result,
      identity: connection.identity,
      namespace: namespace(connection, options),
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options))
    }

    RPC.respond(connection, :respond_activity_task_completed, request, options)
  end

  defp cancel(task, details, connection, options) do
    request = %WS.RespondActivityTaskCanceledRequest{
      task_token: task.task_token,
      resource_id: Temporal.Common.ResourceId.for_activity_task(task),
      details: Connection.encode(scoped(connection, task, options), List.wrap(details)),
      identity: connection.identity,
      namespace: namespace(connection, options),
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options))
    }

    RPC.respond(connection, :respond_activity_task_canceled, request, options)
  end

  defp fail_unknown(type, task, connection, options) do
    error = %Temporal.Failure.ApplicationError{
      message: "no Activity registered for #{type}",
      type: "NotFoundError"
    }

    fail(task, error, [], connection, options)
  end

  defp fail(task, reason, stacktrace, connection, options, extra \\ []) do
    request = %WS.RespondActivityTaskFailedRequest{
      task_token: task.task_token,
      resource_id: Temporal.Common.ResourceId.for_activity_task(task),
      cause: Keyword.get(extra, :cause, :ACTIVITY_TASK_FAILED_CAUSE_UNSPECIFIED),
      failure:
        FailureConverter.to_failure(reason, stacktrace, outcome_scoped(connection, task, options)),
      identity: connection.identity,
      namespace: namespace(connection, options),
      last_heartbeat_details: task.heartbeat_details,
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options))
    }

    RPC.respond(connection, :respond_activity_task_failed, request, options)
  end

  defp namespace(connection, options), do: Keyword.get(options, :namespace, connection.namespace)

  defp metadata(task, connection, options) do
    %{
      activity_type: task.activity_type.name,
      activity_id: task.activity_id,
      workflow_type: task.workflow_type && task.workflow_type.name,
      workflow_id: task.workflow_execution && task.workflow_execution.workflow_id,
      run_id: task.workflow_execution && task.workflow_execution.run_id,
      attempt: task.attempt,
      temporal_namespace: namespace(connection, options),
      temporal_task_queue: Keyword.fetch!(options, :task_queue)
    }
  end

  defp metric_tags(task, connection, options) do
    %{
      namespace: namespace(connection, options),
      task_queue: Keyword.fetch!(options, :task_queue),
      activity_type: task.activity_type.name,
      workflow_type: task.workflow_type && task.workflow_type.name
    }
  end

  # A standalone Activity a Nexus handler started writes its result and failure for the Nexus
  # caller, under the operation's identity the server hands back on the task.
  defp outcome_scoped(connection, task, options) do
    connection
    |> scoped(task, options)
    |> Connection.for_nexus_outcome(Map.get(task, :propagated_nexus_serialization_context))
  end

  defp scoped(connection, task, options) do
    Connection.with_serialization_context(connection,
      workflow_id: task.workflow_execution && task.workflow_execution.workflow_id,
      run_id: task.workflow_execution && task.workflow_execution.run_id,
      workflow_type: Map.get(task, :workflow_type) && task.workflow_type.name,
      activity_id: Map.get(task, :activity_id),
      activity_type: Map.get(task, :activity_type) && task.activity_type.name,
      task_queue: Keyword.get(options, :task_queue)
    )
  end
end
