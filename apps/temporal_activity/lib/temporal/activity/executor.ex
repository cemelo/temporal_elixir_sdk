defmodule Temporal.Activity.Executor do
  @moduledoc false

  require Logger

  alias Temporal.Activity.{Context, Heartbeat}
  alias Temporal.Client.Connection
  alias Temporal.Common.{Duration, Interceptor}
  alias Temporal.Failure.{ApplicationError, CancelledError}

  @pause_failure_type "ActivityPause"
  @reset_failure_type "ActivityReset"

  @spec execute(module(), struct(), Connection.t(), keyword()) ::
          {:ok, term()}
          | {:error, term(), list()}
          | {:async, binary()}
          | {:cancelled, term()}
  def execute(module, task, connection, options) do
    {:ok, cancellation} = Temporal.Activity.Cancellation.start(owner: self())

    connection =
      Connection.with_serialization_context(connection,
        workflow_id: task.workflow_execution && task.workflow_execution.workflow_id,
        run_id: task.workflow_execution && task.workflow_execution.run_id,
        workflow_type: task.workflow_type && task.workflow_type.name,
        activity_id: task.activity_id,
        activity_type: task.activity_type && task.activity_type.name,
        task_queue: Keyword.fetch!(options, :task_queue)
      )

    context = %{
      context(task, connection, options)
      | cancellation: cancellation,
        interceptors: connection.interceptors ++ Keyword.get(options, :interceptors, [])
    }

    Context.attach(context)

    try do
      {:ok, heartbeat_manager} = Heartbeat.start(self(), context, options)
      context = %{context | heartbeat_manager: heartbeat_manager}
      Context.attach(context)

      try do
        {:ok, invoke(module, Connection.decode(connection, task.input), context)}
      catch
        {:temporal_activity_async, token} -> {:async, token}
        :error, %CancelledError{} = error -> cancel(module, error)
        kind, reason -> {:error, {kind, reason}, __STACKTRACE__}
      after
        Heartbeat.stop(heartbeat_manager, context)
      end
    after
      Temporal.Activity.Cancellation.stop(cancellation)
      Context.detach()
    end
  end

  @doc """
  Runs an Activity body through the `:execute_activity` inbound interception stage.

  The single entry point every Activity invocation must go through, wherever it is dispatched from.
  Interception is not decoration: it is where tracing, logging, metrics, and test assertions attach,
  and an invocation path that bypasses this function is invisible to all of them.

  `context` supplies the interceptors, so a caller that has already attached a
  `Temporal.Activity.Context` — as the Worker does for local Activities — gets the same chain a
  dispatched Activity gets, with `info.is_local?` telling an interceptor which it is looking at.
  """
  @spec invoke(module() | (term() -> term()), term(), Context.t(), keyword()) :: term()
  def invoke(module, args, %Context{} = context, options \\ []) do
    input = %{
      module: module,
      activity_type: context.activity_type,
      args: args,
      info: Keyword.get(options, :info, context),
      is_local?: context.is_local?
    }

    terminal = fn %{module: module, args: args, info: info} ->
      cond do
        is_function(module, 1) ->
          module.(args)

        not is_atom(module) ->
          raise ArgumentError, "expected an Activity module or a function"

        function_exported?(module, :execute, 2) ->
          module.execute(args, info)

        function_exported?(module, :execute, 1) ->
          module.execute(args)

        true ->
          raise UndefinedFunctionError,
            module: module,
            function: :execute,
            arity: 1
      end
    end

    Interceptor.call(context.interceptors, :execute_activity, input, terminal)
  end

  defp cancel(module, error) do
    context = %{Context.current!() | cancellation_requested?: true}
    Context.attach(context)

    if function_exported?(module, :on_cancel, 1) do
      try do
        module.on_cancel(context)
      catch
        kind, reason ->
          Logger.error(
            "Temporal Activity #{inspect(module)} on_cancel/1 callback failed\n" <>
              Exception.format(kind, reason, __STACKTRACE__)
          )
      end
    end

    reason =
      case error.cancellation_details || context.cancellation_details do
        %{reason: reason} -> reason
        _none -> nil
      end

    case reason do
      :reset ->
        failure = %ApplicationError{message: "Activity reset", type: @reset_failure_type}
        {:error, {:error, failure}, []}

      :paused ->
        failure = %ApplicationError{message: "Activity paused", type: @pause_failure_type}
        {:error, {:error, failure}, []}

      _other ->
        {:cancelled, error.details}
    end
  end

  defp context(task, connection, options) do
    timeout = Duration.to_milliseconds(task.start_to_close_timeout || 0)
    deadline = if timeout == 0, do: :infinity, else: System.monotonic_time(:millisecond) + timeout

    %Context{
      connection: connection,
      task: task,
      namespace: Keyword.get(options, :namespace, connection.namespace),
      task_queue: Keyword.fetch!(options, :task_queue),
      identity: connection.identity,
      activity_type: task.activity_type && task.activity_type.name,
      activity_id: task.activity_id,
      workflow_type: task.workflow_type && task.workflow_type.name,
      workflow_id: task.workflow_execution && task.workflow_execution.workflow_id,
      run_id: task.workflow_execution && task.workflow_execution.run_id,
      attempt: task.attempt,
      scheduled_time: task.scheduled_time,
      started_time: task.started_time,
      deadline: deadline,
      retry_policy: Map.get(task, :retry_policy),
      priority: Map.get(task, :priority),
      schedule_to_close_timeout: Duration.to_milliseconds(task.schedule_to_close_timeout || 0),
      start_to_close_timeout: timeout,
      heartbeat_timeout: Duration.to_milliseconds(task.heartbeat_timeout || 0),
      current_attempt_scheduled_time: Map.get(task, :current_attempt_scheduled_time),
      is_local?: Keyword.get(options, :is_local?, false),
      heartbeat_details: Connection.decode(connection, task.heartbeat_details),
      headers:
        Temporal.Common.Payloads.decode_header(task.header, header_context(connection, options))
    }
  end

  # The Worker's `:codec_headers` option, carried on the context the header helpers read.
  defp header_context(connection, options) do
    if Keyword.get(options, :codec_headers, false) == true,
      do: Map.put(Map.from_struct(connection), :codec_headers, true),
      else: connection
  end
end
