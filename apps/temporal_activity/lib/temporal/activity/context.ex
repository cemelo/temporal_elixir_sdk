defmodule Temporal.Activity.Context do
  @moduledoc "Execution-local Activity metadata, heartbeat, and cancellation APIs."

  alias Temporal.Activity.{Cancellation, CancellationDetails, Heartbeat}

  @process_key {__MODULE__, :current}

  @enforce_keys [:connection, :task, :namespace, :task_queue, :identity]
  defstruct [
    :connection,
    :task,
    :namespace,
    :task_queue,
    :identity,
    :activity_type,
    :activity_id,
    :workflow_type,
    :workflow_id,
    :run_id,
    :attempt,
    :scheduled_time,
    :started_time,
    :deadline,
    :heartbeat_details,
    :heartbeat_handler,
    :heartbeat_manager,
    :heartbeat_error,
    :cancellation_details,
    :cancellation,
    :retry_policy,
    :priority,
    :schedule_to_close_timeout,
    :start_to_close_timeout,
    :heartbeat_timeout,
    :current_attempt_scheduled_time,
    is_local?: false,
    interceptors: [],
    headers: %{},
    cancellation_requested?: false,
    activity_paused?: false,
    activity_reset?: false
  ]

  @type t :: %__MODULE__{}

  @doc false
  def attach(%__MODULE__{} = context), do: Process.put(@process_key, context)
  @doc false
  def detach, do: Process.delete(@process_key)

  @spec current!() :: t()
  def current! do
    Process.get(@process_key) ||
      raise "Temporal Activity API called outside an Activity execution"
  end

  @doc """
  Runs the SDK's own log attributes or metric tags through the matching interception stage.

  `Temporal.Activity.Logger` and `Temporal.Activity.Metrics` tag every entry with the execution it
  came from; an interceptor gets to add to — or drop from — that set here. That is the only way to
  attach an attribute to *every* line an Activity logs without editing the Activity.

  The stage receives `%{attributes: keyword()}` and returns the keyword list to use. A result that
  is not a keyword list is discarded, because a bad interceptor must not be able to break logging.
  """
  @spec attributes(:log_attributes | :metric_tags, keyword()) :: keyword()
  def attributes(operation, attributes) when operation in [:log_attributes, :metric_tags] do
    case current!().interceptors do
      [] ->
        attributes

      interceptors ->
        result =
          Temporal.Common.Interceptor.call(
            interceptors,
            operation,
            %{attributes: attributes},
            & &1.attributes
          )

        if Keyword.keyword?(result), do: result, else: attributes
    end
  end

  @spec heartbeat([term()] | term()) :: :ok
  def heartbeat(details \\ []) do
    details = List.wrap(details)
    context = %{current!() | heartbeat_details: details}
    attach(context)

    case {context.heartbeat_handler, context.heartbeat_manager} do
      {handler, _manager} when is_function(handler, 1) ->
        mock_heartbeat(context, details, handler)

      {nil, manager} when is_pid(manager) ->
        managed_heartbeat(context, details, manager)

      {nil, _manager} ->
        server_heartbeat(context, details)
    end
  end

  @doc """
  Why the current Activity was cancelled, or `nil` if it has not been.

  Prefer this over `cancellation_requested?/0` when the response should differ by reason — a
  Worker draining (`:worker_shutdown`) wants a checkpoint, an execution the server has forgotten
  (`:not_found`) wants an immediate exit.
  """
  @spec cancellation_details() :: Temporal.Activity.CancellationDetails.t() | nil
  def cancellation_details do
    context = current!()
    _ = cancellation_requested?()
    Process.get(@process_key, context).cancellation_details
  end

  @doc """
  A process that exits with `{:temporal_cancelled, details}` when this Activity is cancelled.

  Monitor it to react to cancellation without polling — see `Temporal.Activity.Cancellation`.

  A token taken *after* cancellation has already happened is already down, so `Process.monitor/1`
  reports `:noproc`. Use `cancellation_details/0` to read the reason; it answers either way.
  """
  @spec cancellation_token() :: pid() | nil
  def cancellation_token, do: current!().cancellation

  @doc """
  Runs `fun` when cancellation arrives, in a process of its own.

  The direct analogue of an abort signal: register the handle that unblocks whatever this Activity
  is waiting on — close the socket, cancel the query — and the blocking call returns.
  """
  @spec on_cancel((CancellationDetails.t() -> term())) :: :ok
  def on_cancel(fun) when is_function(fun, 1),
    do: Cancellation.on_cancel(current!().cancellation, fun)

  @doc """
  Runs `fun` in a task, abandoning it if cancellation arrives.

  For work with no cleanup handle to register — returns `{:error, {:cancelled, details}}` instead
  of waiting for the Activity to time out.
  """
  @spec with_cancellation((-> result)) :: {:ok, result} | {:error, {:cancelled, term()}}
        when result: term()
  def with_cancellation(fun) when is_function(fun, 0) do
    broker = current!().cancellation

    case Cancellation.details(broker) do
      nil ->
        task = Task.async(fun)
        await_outcome(task, if(broker, do: Process.monitor(broker)))

      details ->
        {:error, {:cancelled, details}}
    end
  end

  defp await_outcome(task, token_ref) do
    receive do
      {ref, result} when ref == task.ref ->
        Process.demonitor(task.ref, [:flush])
        if token_ref, do: Process.demonitor(token_ref, [:flush])
        {:ok, result}

      {:DOWN, ref, :process, _pid, {:temporal_cancelled, details}} when ref == token_ref ->
        Task.shutdown(task, :brutal_kill)
        {:error, {:cancelled, details}}

      {:DOWN, ref, :process, _pid, reason} when ref == task.ref ->
        if token_ref, do: Process.demonitor(token_ref, [:flush])
        exit(reason)

      {:DOWN, ref, :process, _pid, _reason} when ref == token_ref ->
        await_outcome(task, nil)
    end
  end

  @spec cancellation_requested?() :: boolean()
  def cancellation_requested? do
    {context, _reason} = refresh_activity_status(current!())
    raise_pending_heartbeat_error(context)
    context.cancellation_requested?
  end

  @spec activity_paused?() :: boolean()
  def activity_paused? do
    {context, _reason} = refresh_activity_status(current!())
    raise_pending_heartbeat_error(context)
    context.activity_paused?
  end

  @doc """
  Whether the server reported this Activity as reset by the last heartbeat.

  A reset discards the Activity's progress, so heartbeat details recorded before it are no longer
  meaningful — an Activity resuming from a checkpoint should start over rather than trust them.
  """
  @spec activity_reset?() :: boolean()
  def activity_reset? do
    {context, _reason} = refresh_activity_status(current!())
    raise_pending_heartbeat_error(context)
    context.activity_reset?
  end

  @doc """
  A `Temporal.Client` built from this Activity's own connection.

  For Activities that need to call back to Temporal — start a child Workflow, signal another
  execution, list executions. Reuses the connection rather than opening one, so it inherits the
  configured codecs, interceptors, and retry policy.
  """
  @spec client() :: struct()
  def client, do: %Temporal.Client{connection: current!().connection}

  @doc "The task token, for completing this Activity asynchronously from elsewhere."
  @spec task_token() :: binary()
  def task_token, do: current!().task.task_token

  @doc """
  Whether this is a Local Activity.

  Local Activities have no server-side heartbeating, so `heartbeat/1` is a no-op for them — worth
  checking before relying on heartbeat details being recorded.
  """
  @spec local?() :: boolean()
  def local?, do: current!().is_local?

  @spec heartbeat_details() :: [term()]
  def heartbeat_details, do: current!().heartbeat_details || []
  @spec attempt() :: pos_integer()
  def attempt, do: current!().attempt

  @spec remaining_time() :: :infinity | non_neg_integer()
  def remaining_time do
    case current!().deadline do
      :infinity -> :infinity
      deadline -> max(deadline - System.monotonic_time(:millisecond), 0)
    end
  end

  @spec do_not_complete_on_return() :: no_return()
  def do_not_complete_on_return, do: throw({:temporal_activity_async, current!().task.task_token})

  @spec sleep(non_neg_integer()) :: :ok
  def sleep(milliseconds) when is_integer(milliseconds) and milliseconds >= 0 do
    {context, reason} = refresh_activity_status(current!())

    if context.cancellation_requested? do
      raise_cancelled(context.cancellation_details || reason)
    else
      raise_pending_heartbeat_error(context)
      wait_for_sleep(context, System.monotonic_time(:millisecond) + milliseconds)
    end
  end

  defp managed_heartbeat(context, details, manager) do
    {context, _reason} = refresh_activity_status(context)
    previous_error = context.heartbeat_error
    context = %{context | heartbeat_error: nil}
    attach(context)

    result = Heartbeat.heartbeat(manager, details)

    context =
      case result do
        {:ok, status} -> apply_heartbeat_status(context, status)
        _other -> context
      end

    {context, _reason} = refresh_activity_status(context)

    case result do
      {:error, _error} = failure ->
        raise_heartbeat_failure(failure)

      {:raise, _kind, _reason, _stacktrace} = failure ->
        raise_heartbeat_failure(failure)

      _success ->
        case previous_error || context.heartbeat_error do
          nil ->
            :ok

          failure ->
            raise_observed_heartbeat_failure(context, failure)
        end
    end
  end

  defp server_heartbeat(context, details) do
    case Heartbeat.record_now(context, details) do
      {:ok, response} ->
        status = Heartbeat.status(response)
        attach(apply_heartbeat_status(context, status))

        if status.cancellation_requested? do
          Cancellation.notify(context.cancellation, status.cancellation_reason)
          send(self(), {:temporal_activity_cancel, status.cancellation_reason})
        end

        :ok

      {:error, error} ->
        raise error
    end
  end

  defp mock_heartbeat(context, details, handler) do
    case handler.(details) do
      :ok ->
        update_heartbeat_context(context, details, context.cancellation_requested?, false)
        :ok

      {:ok, updates} when is_map(updates) ->
        cancelled? = Map.get(updates, :cancellation_requested?, context.cancellation_requested?)
        paused? = Map.get(updates, :activity_paused?, context.activity_paused?)
        update_heartbeat_context(context, details, cancelled?, paused?)
        :ok

      {:cancel, reason} ->
        update_heartbeat_context(context, details, true, context.activity_paused?)
        raise_cancelled(reason)

      {:error, error} ->
        raise error
    end
  end

  defp update_heartbeat_context(context, details, cancelled?, paused?) do
    attach(%{
      context
      | heartbeat_details: details,
        cancellation_requested?: cancelled?,
        activity_paused?: paused?
    })
  end

  defp refresh_activity_status(context, reason \\ nil) do
    manager = context.heartbeat_manager

    receive do
      {:temporal_activity_heartbeat_status, ^manager, update} when is_pid(manager) ->
        {context, reason} = apply_manager_update(context, update, reason)
        refresh_activity_status(context, reason)

      {:temporal_activity_cancel, cancellation_reason} ->
        Cancellation.notify(context.cancellation, cancellation_reason)

        context = %{
          context
          | cancellation_requested?: true,
            cancellation_details:
              context.cancellation_details || CancellationDetails.from_term(cancellation_reason)
        }

        refresh_activity_status(context, cancellation_reason)
    after
      0 ->
        attach(context)
        {context, reason}
    end
  end

  defp apply_manager_update(context, %{} = status, reason) do
    context = apply_heartbeat_status(context, status)

    reason =
      if Map.get(status, :cancellation_requested?, false),
        do: reason || Map.get(status, :cancellation_reason) || :cancel_requested,
        else: reason

    {context, reason}
  end

  defp apply_manager_update(context, {:heartbeat_failure, id, failure}, reason) do
    heartbeat_error =
      context.heartbeat_error || {:managed, context.heartbeat_manager, id, failure}

    {%{context | heartbeat_error: heartbeat_error}, reason}
  end

  defp apply_manager_update(context, failure, reason)
       when elem(failure, 0) in [:error, :raise] do
    context = %{context | heartbeat_error: context.heartbeat_error || failure}
    {context, reason}
  end

  defp apply_heartbeat_status(context, status) do
    cancelled? =
      context.cancellation_requested? or Map.get(status, :cancellation_requested?, false)

    cancellation_details =
      cond do
        not cancelled? -> context.cancellation_details
        context.cancellation_details -> context.cancellation_details
        true -> CancellationDetails.from_term(Map.get(status, :cancellation_reason))
      end

    %{
      context
      | cancellation_requested?: cancelled?,
        cancellation_details: cancellation_details,
        activity_paused?: Map.get(status, :activity_paused?, context.activity_paused?),
        activity_reset?: Map.get(status, :activity_reset?, context.activity_reset?)
    }
  end

  defp wait_for_sleep(context, deadline) do
    manager = context.heartbeat_manager
    timeout = max(deadline - System.monotonic_time(:millisecond), 0)

    receive do
      {:temporal_activity_cancel, reason} ->
        Cancellation.notify(context.cancellation, reason)
        details = context.cancellation_details || CancellationDetails.from_term(reason)
        attach(%{context | cancellation_requested?: true, cancellation_details: details})
        raise_cancelled(details)

      {:temporal_activity_heartbeat_status, ^manager, update} when is_pid(manager) ->
        {context, reason} = apply_manager_update(context, update, nil)
        {context, reason} = refresh_activity_status(context, reason)

        if context.cancellation_requested? do
          raise_cancelled(context.cancellation_details || reason)
        else
          raise_pending_heartbeat_error(context)
          wait_for_sleep(context, deadline)
        end
    after
      timeout ->
        {context, reason} = refresh_activity_status(context)

        if context.cancellation_requested? do
          raise_cancelled(context.cancellation_details || reason)
        else
          raise_pending_heartbeat_error(context)
          :ok
        end
    end
  end

  defp raise_pending_heartbeat_error(%{heartbeat_error: nil}), do: :ok

  defp raise_pending_heartbeat_error(context) do
    raise_observed_heartbeat_failure(context, context.heartbeat_error)
  end

  defp raise_observed_heartbeat_failure(
         context,
         {:managed, manager, id, failure}
       ) do
    attach(%{context | heartbeat_error: nil})
    Heartbeat.error_observed(manager, id)
    raise_heartbeat_failure(failure)
  end

  defp raise_observed_heartbeat_failure(context, failure) do
    attach(%{context | heartbeat_error: nil})
    raise_heartbeat_failure(failure)
  end

  defp raise_heartbeat_failure({:error, error}), do: raise(error)

  defp raise_heartbeat_failure({:raise, kind, reason, stacktrace}),
    do: :erlang.raise(kind, reason, stacktrace)

  defp raise_cancelled(reason) do
    details = CancellationDetails.from_term(reason)

    raise Temporal.Failure.CancelledError,
      message: "activity cancelled: #{CancellationDetails.describe(details)}",
      cancellation_details: details
  end
end
