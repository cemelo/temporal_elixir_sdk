defmodule Temporal.Worker.Executor.Activity do
  @moduledoc false

  alias Temporal.Worker.DeploymentOptions
  alias Temporal.Activity.Executor
  alias Temporal.Client.Connection
  alias Temporal.Common.Metrics, as: CommonMetrics
  alias Temporal.Common.{FailureConverter, Telemetry}
  alias Temporal.Worker.{Metrics, RPC}
  alias Temporal.Api.Workflowservice.V1, as: WS

  def execute(task, options) do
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
        {complete(task, result, connection, options), :ok, nil}

      {:async, _task_token} ->
        {:ok, :async, nil}

      {:cancelled, details} ->
        {cancel(task, details, connection, options), :cancelled, nil}

      {:error, {_kind, reason}, stacktrace} ->
        {fail(task, reason, stacktrace, connection, options), :failed,
         CommonMetrics.failure_reason(reason)}
    end
  end

  defp complete(task, result, connection, options) do
    request = %WS.RespondActivityTaskCompletedRequest{
      task_token: task.task_token,
      result: Connection.encode(scoped(connection, task, options), [result]),
      identity: connection.identity,
      namespace: namespace(connection, options),
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options))
    }

    RPC.respond(connection, :respond_activity_task_completed, request, options)
  end

  defp cancel(task, details, connection, options) do
    request = %WS.RespondActivityTaskCanceledRequest{
      task_token: task.task_token,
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

  defp fail(task, reason, stacktrace, connection, options) do
    request = %WS.RespondActivityTaskFailedRequest{
      task_token: task.task_token,
      failure: FailureConverter.to_failure(reason, stacktrace, scoped(connection, task, options)),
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
