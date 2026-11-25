defmodule Temporal.Worker.Executor.Workflow do
  @moduledoc false

  alias Temporal.Worker.DeploymentOptions
  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.Taskqueue.V1.{StickyExecutionAttributes, TaskQueue}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Service
  alias Temporal.Common.Metrics, as: CommonMetrics
  alias Temporal.Common.{Duration, FailureConverter, Telemetry}
  alias Temporal.Failure.{ApplicationError, DeterminismError}
  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor
  alias Temporal.Worker.Executor.LocalActivity
  alias Temporal.Worker.{CompletionPages, Metrics, PayloadGuard, RPC, SlotSupplier}
  alias Temporal.Worker.{WorkflowCache, WorkflowHistory}
  alias Temporal.Worker.WorkflowCache.Entry
  alias Temporal.Workflow.{Codec, Command, Runtime}
  alias Temporal.Workflow.History.Index

  @terminal_commands [
    :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
    :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
    :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
    :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION
  ]

  def execute(task, options) do
    connection = Keyword.fetch!(options, :connection)
    type = task.workflow_type.name

    {result, _failure_reason} =
      Telemetry.span(
        [:workflow, :task],
        metadata(task, connection, options),
        fn -> run_task(task, type, connection, options) end,
        &task_metadata/1
      )

    result
  end

  defp run_task(task, type, connection, options) do
    with {:ok, module} <- fetch_module(options, type),
         runtime_options = runtime_options(task, connection, options),
         {:ok, index} <- guarded_index(task, connection, runtime_options, options),
         {:ok, result} <- run_bounded(module, task, index, runtime_options, options),
         {:ok, result} <- externalize(result, task, connection, options) do
      {complete_task(task, result, index, connection, with_versioning(options, module)), nil}
    else
      {:error, reason, stacktrace} ->
        {fail_task(task, reason, stacktrace, connection, options),
         CommonMetrics.failure_reason(reason)}

      {:error, reason} ->
        {fail_task(task, reason, [], connection, options), CommonMetrics.failure_reason(reason)}
    end
  end

  # Building the index decodes history, which retrieves externally stored payloads. A storage
  # failure there is reported as a Workflow Task failure, which the server retries, instead of
  # crashing the task process and leaving the task to time out.
  defp guarded_index(task, connection, runtime_options, options) do
    prepare_index(task, connection, runtime_options, options)
  rescue
    error ->
      if PayloadGuard.storage_error?(error),
        do: {:error, error, __STACKTRACE__},
        else: reraise(error, __STACKTRACE__)
  end

  defp completion_info(options) do
    case Keyword.fetch(options, :namespace_info) do
      {:ok, info} -> info
      :error -> Temporal.Worker.NamespaceInfo.get(Keyword.get(options, :id))
    end
  end

  # Large payloads are stored externally here, once, on the commands actually being sent, and not
  # when Workflow code encodes them: that code runs again on every replay.
  defp externalize(result, task, connection, options) do
    context = %{
      kind: :workflow,
      namespace: namespace(connection, options),
      id: task.workflow_execution.workflow_id,
      run_id: task.workflow_execution.run_id,
      type: task.workflow_type.name
    }

    # Only the fields that go on the wire are visited; the result is the runtime's own struct.
    outbound =
      result
      |> Map.take([:commands, :query_results, :messages, :legacy_query_result])
      |> PayloadGuard.externalize(connection, context)

    # Checked after storing, so a payload that was moved out no longer counts against the limit.
    with :ok <- PayloadGuard.check_limits(Map.take(outbound, [:commands, :messages]), options),
         :ok <- CompletionPages.check_size(outbound.commands, completion_info(options)) do
      {:ok, Map.merge(result, outbound)}
    end
  rescue
    error ->
      if PayloadGuard.storage_error?(error),
        do: {:error, error, __STACKTRACE__},
        else: reraise(error, __STACKTRACE__)
  end

  defp task_metadata({result, failure_reason}) do
    result
    |> Telemetry.result_metadata()
    |> Map.merge(%{
      outcome: if(failure_reason, do: :failed, else: :ok),
      failure_reason: failure_reason
    })
  end

  defp with_versioning(options, module) do
    declared =
      if function_exported?(module, :__temporal_versioning_behavior__, 0),
        do: module.__temporal_versioning_behavior__()

    behavior =
      DeploymentOptions.resolve_behavior!(
        Keyword.get(options, :deployment_options),
        declared,
        module
      )

    Keyword.put(options, :versioning_behavior, behavior)
  end

  defp interceptors(connection, options) do
    connection.interceptors ++ Keyword.get(options, :interceptors, [])
  end

  defp fetch_module(options, type) do
    case Map.fetch(Keyword.fetch!(options, :workflows), type) do
      {:ok, module} ->
        {:ok, module}

      :error ->
        {:error,
         %ApplicationError{
           message: "no Workflow registered for #{type}",
           type: "WorkflowNotRegistered",
           non_retryable: true
         }}
    end
  end

  defp runtime_options(task, connection, options) do
    [
      namespace: Keyword.get(options, :namespace, connection.namespace),
      task_queue: Keyword.fetch!(options, :task_queue),
      workflow_id: task.workflow_execution.workflow_id,
      run_id: task.workflow_execution.run_id,
      workflow_type: task.workflow_type.name,
      data_converter: connection.data_converter,
      payload_codecs: connection.payload_codecs,
      encode_common_attributes: connection.encode_common_attributes,
      codec_headers: Keyword.get(options, :codec_headers, false),
      external_storage: Map.get(connection, :external_storage),
      query_only: query_only?(task),
      interceptors: interceptors(connection, options),
      local_activity_hooks: LocalActivity.hooks(connection, options)
    ]
  end

  defp prepare_index(task, connection, runtime_options, options) do
    codec = Codec.from_options(runtime_options)
    cache = Keyword.get(options, :workflow_cache)
    cached = take_cached(cache, task.workflow_execution.run_id)

    with {:ok, events} <- task_history(task, connection, options) do
      case WorkflowHistory.index(cached, task, events, codec) do
        {:ok, index} ->
          {:ok, index}

        :rebuild ->
          rebuild_index(task, connection, options, codec)
      end
    end
  end

  defp rebuild_index(task, connection, options, codec) do
    with {:ok, full_events} <- full_history(task, connection, options),
         :ok <- WorkflowHistory.validate_full(task, full_events) do
      {:ok, Index.build(full_events, codec)}
    end
  end

  defp complete_task(task, result, index, connection, options) do
    case respond(task, result, connection, options) do
      {:ok, response} = success ->
        report_outcome(task, result, index, connection, options)
        maybe_cache(task, result, index, response, options)
        dispatch_eager_activities(response, options)
        success

      error ->
        evict(task, options)
        error
    end
  end

  defp respond(task, %{legacy_query_result: legacy}, connection, options)
       when not is_nil(legacy) do
    request = %WS.RespondQueryTaskCompletedRequest{
      task_token: task.task_token,
      completed_type: legacy.result_type,
      query_result: legacy.answer,
      error_message: legacy.error_message,
      failure: legacy.failure,
      namespace: namespace(connection, options)
    }

    RPC.respond(connection, :respond_query_task_completed, request, options)
  end

  defp respond(task, result, connection, options) do
    request = %WS.RespondWorkflowTaskCompletedRequest{
      task_token: task.task_token,
      commands: result.commands,
      identity: connection.identity,
      sticky_attributes: sticky_attributes(result, options),
      namespace: namespace(connection, options),
      resource_id: Temporal.Common.ResourceId.workflow(task.workflow_execution.workflow_id),
      query_results: result.query_results,
      messages: result.messages,
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options)),
      versioning_behavior:
        Keyword.get(options, :versioning_behavior, :VERSIONING_BEHAVIOR_UNSPECIFIED),
      worker_instance_key: Keyword.fetch!(options, :id),
      worker_control_task_queue:
        Temporal.Worker.Commands.control_queue_for(
          Keyword.get(options, :id),
          namespace(connection, options)
        )
    }

    # Split across several requests when it is too large for one and the Namespace allows it.
    CompletionPages.respond(connection, request, options)
  end

  # An Activity scheduled with `eager: true` is returned inline with the Workflow Task response
  # instead of being queued, so this Worker owns it. Each one takes an Activity slot before it runs
  # and is released afterwards; if no slot is free the task is left to time out and be redelivered
  # through the Task Queue, which is the server's own fallback.
  defp dispatch_eager_activities(%{activity_tasks: [_ | _] = tasks}, options) do
    slots = Keyword.get(options, :activity_slots)
    supervisor = Keyword.get(options, :task_supervisor)

    Enum.each(tasks, &dispatch_eager_activity(&1, slots, supervisor, options))
  end

  defp dispatch_eager_activities(_response, _options), do: :ok

  defp dispatch_eager_activity(task, slots, supervisor, options) do
    case reserve_activity_slot(slots, options) do
      :ok ->
        case start_eager_activity(supervisor, task, slots, options) do
          {:ok, _pid} -> :ok
          _not_started -> release_activity_slot(slots, :failed)
        end

      :full ->
        :ok
    end
  end

  defp start_eager_activity(nil, task, slots, options) do
    run_eager_activity(task, slots, options)
    {:ok, self()}
  end

  defp start_eager_activity(supervisor, task, slots, options) do
    Task.Supervisor.start_child(supervisor, fn -> run_eager_activity(task, slots, options) end)
  end

  defp run_eager_activity(task, slots, options) do
    occupy_activity_slot(slots)
    ActivityExecutor.execute(task, options)
    release_activity_slot(slots, :completed, occupied?: true)
  catch
    kind, reason ->
      release_activity_slot(slots, :failed, occupied?: true)
      :erlang.raise(kind, reason, __STACKTRACE__)
  end

  defp reserve_activity_slot(nil, _options), do: :ok

  defp reserve_activity_slot(slots, options) do
    SlotSupplier.try_acquire(slots, %{
      type: :activity,
      task_queue: Keyword.get(options, :task_queue),
      sticky?: false
    })
  end

  defp occupy_activity_slot(nil), do: :ok
  defp occupy_activity_slot(slots), do: SlotSupplier.occupy(slots)

  defp release_activity_slot(slots, outcome, options \\ [])
  defp release_activity_slot(nil, _outcome, _options), do: :ok

  defp release_activity_slot(slots, outcome, options),
    do: SlotSupplier.release(slots, outcome, options)

  @default_execution_timeout 10_000

  defp run_bounded(module, task, index, runtime_options, options) do
    case Keyword.get(options, :workflow_execution_timeout, @default_execution_timeout) do
      :infinity ->
        Runtime.run(module, task, index, runtime_options)

      timeout ->
        bounded(module, task, index, runtime_options, timeout)
    end
  end

  defp bounded(module, task, index, runtime_options, timeout) do
    runtime_options = Keyword.put(runtime_options, :execution_monitor, self())
    worker = Task.async(fn -> Runtime.run(module, task, index, runtime_options) end)

    try do
      case yield_excluding_local_activities(worker, timeout, 0, 0) do
        {:ok, result} ->
          result

        {:exit, {reason, stacktrace}} when is_list(stacktrace) ->
          {:error, reason, stacktrace}

        {:exit, reason} ->
          {:error, reason}

        nil ->
          {:error,
           %ApplicationError{
             message:
               "Workflow code did not yield within #{timeout}ms. A Workflow Task must not block: " <>
                 "move long or blocking work into an Activity, or raise " <>
                 ":workflow_execution_timeout on the Worker if this Workflow legitimately computes " <>
                 "for that long in-task.",
             type: "WorkflowTaskTimeout",
             non_retryable: false
           }}
      end
    after
      drain_local_activity_reports(0, 0)
    end
  end

  defp yield_excluding_local_activities(worker, timeout, open, credit) do
    case Task.yield(worker, timeout) do
      nil ->
        {open, credit} = drain_local_activity_reports(open, credit)

        cond do
          open > 0 -> yield_excluding_local_activities(worker, timeout, open, credit)
          credit > 0 -> yield_excluding_local_activities(worker, credit, open, 0)
          true -> Task.shutdown(worker, :brutal_kill)
        end

      result ->
        result
    end
  end

  defp drain_local_activity_reports(open, credit) do
    receive do
      :temporal_local_activity_await_started ->
        drain_local_activity_reports(open + 1, credit)

      {:temporal_local_activity_await_finished, elapsed} ->
        drain_local_activity_reports(open - 1, credit + elapsed)
    after
      0 -> {open, credit}
    end
  end

  defp fail_task(task, reason, stacktrace, connection, options) do
    if fail_execution?(reason, options) do
      fail_workflow_execution(task, reason, stacktrace, connection, options)
    else
      fail_workflow_task(task, reason, stacktrace, connection, options)
    end
  end

  defp fail_execution?(reason, options) do
    case Keyword.get(options, :workflow_failure_error_types, []) do
      [] -> false
      types -> Enum.any?(types, &matches_failure?(&1, unwrap(reason)))
    end
  end

  defp unwrap({:error, reason}), do: reason
  defp unwrap(reason), do: reason

  defp matches_failure?(:nondeterminism, reason), do: is_struct(reason, DeterminismError)
  defp matches_failure?(module, reason) when is_atom(module), do: is_struct(reason, module)

  defp matches_failure?(_type, _reason), do: false

  defp fail_workflow_execution(task, reason, stacktrace, connection, options) do
    result = %{
      commands: [Command.fail(connection, unwrap(reason), stacktrace)],
      query_results: %{},
      messages: []
    }

    complete_task(task, result, nil, connection, failure_versioning(task, options))
  end

  defp failure_versioning(task, options) do
    case fetch_module(options, task.workflow_type.name) do
      {:ok, module} -> with_versioning(options, module)
      {:error, _unregistered} -> options
    end
  rescue
    ArgumentError -> options
  end

  defp fail_workflow_task(task, reason, stacktrace, connection, options) do
    evict(task, options)

    request = %WS.RespondWorkflowTaskFailedRequest{
      task_token: task.task_token,
      cause: workflow_task_failure_cause(reason),
      failure: FailureConverter.to_failure(reason, stacktrace, connection),
      identity: connection.identity,
      namespace: namespace(connection, options),
      resource_id: Temporal.Common.ResourceId.workflow(task.workflow_execution.workflow_id),
      deployment_options: DeploymentOptions.to_proto(Keyword.get(options, :deployment_options))
    }

    RPC.respond(connection, :respond_workflow_task_failed, request, options)
  end

  defp workflow_task_failure_cause({:error, reason}), do: workflow_task_failure_cause(reason)

  defp workflow_task_failure_cause(%DeterminismError{}),
    do: :WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR

  defp workflow_task_failure_cause(reason) do
    cond do
      PayloadGuard.storage_error?(reason) ->
        :WORKFLOW_TASK_FAILED_CAUSE_EXTERNAL_STORAGE_FAILURE

      PayloadGuard.too_large?(reason) ->
        :WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE

      CompletionPages.request_too_large?(reason) ->
        :WORKFLOW_TASK_FAILED_CAUSE_REQUEST_TOO_LARGE

      true ->
        :WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE
    end
  end

  defp sticky_attributes(result, options) do
    if Keyword.get(options, :sticky_execution, false) and cacheable?(result) do
      %StickyExecutionAttributes{
        worker_task_queue: %TaskQueue{
          name: Keyword.fetch!(options, :sticky_task_queue),
          kind: :TASK_QUEUE_KIND_STICKY,
          normal_name: Keyword.fetch!(options, :task_queue)
        },
        schedule_to_start_timeout:
          options
          |> Keyword.get(:sticky_queue_schedule_to_start_timeout, {5, :second})
          |> Duration.to_proto()
      }
    end
  end

  defp maybe_cache(task, result, index, response, options) do
    cache = Keyword.get(options, :workflow_cache)
    reset_event_id = Map.get(response, :reset_history_event_id, 0)

    if cache && cacheable?(result) && reset_event_id == 0 do
      previous_started_event_id =
        if task.started_event_id > 0,
          do: task.started_event_id,
          else: task.previous_started_event_id

      entry = %Entry{index: index, previous_started_event_id: previous_started_event_id}

      WorkflowCache.put(cache, task.workflow_execution.run_id, entry)
    else
      evict(task, options)
    end
  end

  defp report_outcome(task, result, index, connection, options) do
    case Enum.find(result.commands, &(&1.command_type in @terminal_commands)) do
      nil ->
        :ok

      command ->
        tags =
          task
          |> metadata(connection, options)
          |> Map.put(:outcome, workflow_outcome(command.command_type))

        Metrics.workflow_outcome(tags)

        case workflow_started_at(index) do
          nil ->
            :ok

          started ->
            case Metrics.elapsed_native_since(started) do
              nil -> :ok
              elapsed -> Metrics.workflow_endtoend(tags, elapsed)
            end
        end
    end
  end

  defp workflow_outcome(:COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION), do: :completed
  defp workflow_outcome(:COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION), do: :failed
  defp workflow_outcome(:COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION), do: :cancelled
  defp workflow_outcome(:COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION), do: :continued_as_new

  defp workflow_started_at(%Index{start: {%{event_time: %{} = event_time}, _attrs}}),
    do: event_time

  defp workflow_started_at(_index), do: nil

  defp cacheable?(result) do
    Enum.all?(result.commands, &(&1.command_type not in @terminal_commands))
  end

  defp take_cached(nil, _run_id), do: nil

  defp take_cached(cache, run_id) do
    case WorkflowCache.take(cache, run_id) do
      {:ok, entry} -> entry
      :miss -> nil
    end
  end

  defp evict(task, options) do
    if cache = Keyword.get(options, :workflow_cache) do
      WorkflowCache.delete(cache, task.workflow_execution.run_id)
    end

    :ok
  end

  defp task_history(task, connection, options) do
    events = if task.history, do: task.history.events, else: []

    if empty_token?(task.next_page_token) do
      {:ok, events}
    else
      fetch_history_pages(task, task.next_page_token, [events], connection, options)
    end
  end

  defp full_history(task, connection, options) do
    fetch_history_pages(task, <<>>, [], connection, options)
  end

  defp fetch_history_pages(task, token, chunks, connection, options) do
    request = %WS.GetWorkflowExecutionHistoryRequest{
      namespace: namespace(connection, options),
      execution: %WorkflowExecution{
        workflow_id: task.workflow_execution.workflow_id,
        run_id: task.workflow_execution.run_id
      },
      maximum_page_size: Keyword.get(options, :history_page_size, 1_000),
      next_page_token: token,
      history_event_filter_type: :HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
      skip_archival: true
    }

    with {:ok, response} <-
           Service.rpc(connection, :workflow, :get_workflow_execution_history, request, options) do
      events = if response.history, do: response.history.events, else: []
      chunks = [events | chunks]

      if empty_token?(response.next_page_token) do
        {:ok, chunks |> Enum.reverse() |> List.flatten()}
      else
        fetch_history_pages(task, response.next_page_token, chunks, connection, options)
      end
    end
  end

  defp empty_token?(token), do: token in [nil, <<>>, ""]

  defp query_only?(task), do: not is_nil(task.query) and map_size(task.queries || %{}) == 0
  defp namespace(connection, options), do: Keyword.get(options, :namespace, connection.namespace)

  defp metadata(task, connection, options) do
    %{
      workflow_type: task.workflow_type.name,
      workflow_id: task.workflow_execution.workflow_id,
      run_id: task.workflow_execution.run_id,
      attempt: task.attempt,
      temporal_namespace: Keyword.get(options, :namespace, connection.namespace),
      temporal_task_queue: Keyword.fetch!(options, :task_queue),
      replaying?: task.previous_started_event_id > 0
    }
  end
end
