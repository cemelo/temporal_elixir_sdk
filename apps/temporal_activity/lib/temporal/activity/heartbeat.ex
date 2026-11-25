defmodule Temporal.Activity.Heartbeat do
  @moduledoc false
  use GenServer

  require Logger

  alias Temporal.Api.Workflowservice.V1.RecordActivityTaskHeartbeatRequest
  alias Temporal.Client.{Connection, Service}
  alias Temporal.Common.Duration

  @default_throttle_interval 30_000
  @max_throttle_interval 60_000

  @default_local_timeout_buffer 5_000

  @default_stop_timeout 16_000
  @stop_timeout_margin 100
  @default_initial_retry_backoff 100
  @default_max_retry_backoff 1_000
  @retryable_statuses [4, 13, 14]
  @not_found_status 5
  @status_message :temporal_activity_heartbeat_status

  @type failure :: {:error, term()} | {:raise, :error | :exit | :throw, term(), list()}
  @type delivery_result :: {:ok, map()} | {:transient, term()} | {:failure, failure()}

  @doc false
  def start(owner, context, options) when is_pid(owner) do
    throttle_interval = throttle_interval(context.task, options)
    initial_retry_backoff = min(@default_initial_retry_backoff, throttle_interval)

    GenServer.start(__MODULE__,
      owner: owner,
      context: context,
      throttle_interval: throttle_interval,
      local_timeout_buffer: local_timeout_buffer(options),
      initial_retry_backoff: initial_retry_backoff,
      max_retry_backoff: min(@default_max_retry_backoff, throttle_interval)
    )
  end

  @doc """
  How long the timeout watchdog waits past a deadline before acting.

  The server owns the timeout; this worker only mirrors it locally, and the two clocks do not
  agree to the millisecond. Firing exactly on the deadline races the server -- and a heartbeat
  already in flight -- so the watchdog deliberately fires late.
  """
  @spec local_timeout_buffer(keyword()) :: non_neg_integer()
  def local_timeout_buffer(options),
    do:
      options
      |> Keyword.get(:local_timeout_buffer_for_activities, @default_local_timeout_buffer)
      |> Duration.to_milliseconds()

  @doc false
  @spec heartbeat(pid(), [term()]) :: :ok | {:ok, map()} | failure()
  def heartbeat(manager, details), do: GenServer.call(manager, {:heartbeat, details}, :infinity)

  @doc false
  def error_observed(manager, id) when is_pid(manager),
    do: GenServer.cast(manager, {:error_observed, id})

  @doc false
  def stop(nil), do: :ok
  def stop(manager) when is_pid(manager), do: stop(manager, @default_stop_timeout)

  @doc false
  def stop(nil, _context_or_timeout), do: :ok

  def stop(manager, context) when is_pid(manager) and is_map(context) do
    timeout =
      try do
        heartbeat_rpc_timeout(context) + @stop_timeout_margin
      catch
        _kind, _reason -> @default_stop_timeout
      end

    stop(manager, timeout)
  end

  def stop(manager, timeout) when is_pid(manager) and is_integer(timeout) and timeout > 0 do
    try do
      GenServer.call(manager, :flush_and_stop, timeout)
      :ok
    catch
      _kind, _reason ->
        if Process.alive?(manager), do: Process.exit(manager, :kill)
        :ok
    end
  end

  @doc """
  The interval heartbeats from this Activity are coalesced into.

  Always `min(heartbeat_timeout × 0.8, ceiling)`, matching sdk-core. A configured
  `:heartbeat_throttle_interval` supplies only the value used when the Activity declares *no*
  heartbeat timeout; it can never replace the derivation. Taking it verbatim starved every Activity
  whose heartbeat timeout was shorter than the configured interval -- with the timeout watchdog in
  place, visibly, as an SDK-side cancellation.
  """
  @spec throttle_interval(map(), keyword()) :: pos_integer()
  def throttle_interval(task, options) do
    default =
      options
      |> Keyword.get(:heartbeat_throttle_interval, @default_throttle_interval)
      |> Duration.to_milliseconds()

    ceiling =
      options
      |> Keyword.get(:max_heartbeat_throttle_interval, @max_throttle_interval)
      |> Duration.to_milliseconds()

    derived =
      case Map.get(task, :heartbeat_timeout) do
        nil ->
          default

        heartbeat_timeout ->
          case Duration.to_milliseconds(heartbeat_timeout) do
            0 -> default
            timeout -> max(div(timeout * 4, 5), 1)
          end
      end

    interval = min(derived, ceiling)

    if is_integer(interval) and interval > 0 do
      interval
    else
      raise ArgumentError,
            "heartbeat throttling must resolve to at least one millisecond, got: " <>
              inspect(interval)
    end
  end

  @doc false
  @spec retryable?(term()) :: boolean()
  def retryable?(%GRPC.RPCError{status: status}), do: status in @retryable_statuses
  def retryable?(_error), do: false

  @doc """
  Whether a heartbeat failure means the Activity no longer exists server-side.

  The Activity has been cancelled, timed out, or completed elsewhere. Every other SDK converts this
  into cancellation so the Activity can stop cooperatively; surfacing the raw transport error into
  user code would make routine cancellation look like an outage.
  """
  @spec not_found?(term()) :: boolean()
  def not_found?(%GRPC.RPCError{status: @not_found_status}), do: true
  def not_found?(_error), do: false

  @doc """
  The Activity status a heartbeat response reports.

  The server answers a heartbeat with three independent flags, and each of the three means the
  Activity should stop: an explicit cancel, an operator pause, and a Workflow reset. The reason is
  carried alongside the flags because it is the only place the Activity can learn it — by the time
  the status reaches the Activity process the response is gone.
  """
  @spec status(map()) :: map()
  def status(response) do
    cancelled? = Map.get(response, :cancel_requested, false)
    paused? = Map.get(response, :activity_paused, false)
    reset? = Map.get(response, :activity_reset, false)

    %{
      cancellation_requested?: cancelled? or paused? or reset?,
      activity_paused?: paused?,
      activity_reset?: reset?,
      cancellation_reason: cancellation_reason(cancelled?, paused?, reset?)
    }
  end

  # Explicit cancellation wins, followed by reset and pause.
  defp cancellation_reason(true, _paused?, _reset?), do: :cancel_requested
  defp cancellation_reason(false, _paused?, true), do: :reset
  defp cancellation_reason(false, true, false), do: :paused
  defp cancellation_reason(false, false, false), do: nil

  defp gone_status(state) do
    Temporal.Activity.Cancellation.notify(state.context.cancellation, :not_found)

    %{
      cancellation_requested?: true,
      activity_paused?: false,
      activity_reset?: false,
      cancellation_reason: :not_found
    }
  end

  @doc false
  def record_now(context, details) do
    request = %RecordActivityTaskHeartbeatRequest{
      task_token: context.task.task_token,
      resource_id: Temporal.Common.ResourceId.for_activity_task(context.task),
      details: Connection.encode(context.connection, details),
      identity: context.identity,
      namespace: context.namespace
    }

    Service.rpc(context.connection, :workflow, :record_activity_task_heartbeat, request,
      timeout: heartbeat_rpc_timeout(context)
    )
  end

  @impl true
  def init(options) do
    owner = Keyword.fetch!(options, :owner)
    initial_retry_backoff = Keyword.fetch!(options, :initial_retry_backoff)

    {:ok,
     %{
       owner: owner,
       owner_monitor: Process.monitor(owner),
       context: Keyword.fetch!(options, :context),
       throttle_interval: Keyword.fetch!(options, :throttle_interval),
       local_timeout_buffer:
         Keyword.get(options, :local_timeout_buffer, @default_local_timeout_buffer),
       initial_retry_backoff: initial_retry_backoff,
       max_retry_backoff: Keyword.fetch!(options, :max_retry_backoff),
       retry_backoff: initial_retry_backoff,
       first_attempted?: false,
       pending?: false,
       pending_details: nil,
       timer: nil,
       last_attempt_at: nil,
       last_success_at: nil,
       started_at: System.monotonic_time(:millisecond),
       timeout_timer: nil,
       timed_out?: false,
       unobserved_failure: nil
     }
     |> schedule_timeout_watch()}
  end

  @impl true
  def handle_call({:heartbeat, details}, _from, %{first_attempted?: false} = state) do
    state = %{state | first_attempted?: true}

    if deadline_expired?(state) do
      {:reply, :ok, state}
    else
      {result, state} = attempt(state, details)

      case result do
        {:ok, status} ->
          state = reset_retry(state)
          notify(state, status)
          {:reply, {:ok, status}, state}

        {:transient, _error} ->
          {:reply, :ok, retain_for_retry(state, details)}

        {:failure, failure} ->
          {:reply, failure, reset_retry(state)}
      end
    end
  end

  def handle_call({:heartbeat, details}, _from, state) do
    state =
      if deadline_expired?(state) do
        state |> cancel_timer() |> clear_pending() |> reset_retry()
      else
        state |> put_pending(details) |> schedule_throttled()
      end

    {:reply, :ok, state}
  end

  def handle_call(:flush_and_stop, _from, state) do
    state = state |> cancel_timer() |> log_and_clear_unobserved()

    state =
      cond do
        not state.pending? ->
          state

        deadline_expired?(state) ->
          state |> clear_pending() |> reset_retry()

        true ->
          details = state.pending_details
          {result, state} = attempt(clear_pending(state), details)

          case result do
            {:ok, status} -> notify(state, status)
            {:transient, _error} -> :ok
            {:failure, failure} -> log_nonretryable(state, failure)
          end

          reset_retry(state)
      end

    {:stop, :normal, :ok, state}
  end

  @impl true
  def handle_cast(
        {:error_observed, id},
        %{unobserved_failure: {id, _failure}} = state
      ) do
    state = %{state | unobserved_failure: nil}

    state =
      if deadline_expired?(state) do
        state |> cancel_timer() |> clear_pending() |> reset_retry()
      else
        schedule_throttled(state)
      end

    {:noreply, state}
  end

  def handle_cast({:error_observed, _stale_id}, state), do: {:noreply, state}

  @impl true
  def handle_info({:heartbeat_timer, token}, %{timer: {_timer, token}} = state) do
    state = %{state | timer: nil}

    cond do
      not state.pending? ->
        {:noreply, state}

      deadline_expired?(state) ->
        {:noreply, state |> clear_pending() |> reset_retry()}

      true ->
        details = state.pending_details
        {result, state} = attempt(clear_pending(state), details)

        state =
          case result do
            {:ok, status} ->
              notify(state, status)
              reset_retry(state)

            {:transient, _error} ->
              retain_for_retry(state, details)

            {:failure, failure} ->
              id = make_ref()
              notify(state, {:heartbeat_failure, id, failure})
              %{reset_retry(state) | unobserved_failure: {id, failure}}
          end

        {:noreply, state}
    end
  end

  def handle_info({:heartbeat_timer, _stale_token}, state), do: {:noreply, state}

  # Heartbeat responses do not report timeouts, so mirror server deadlines locally.
  def handle_info({:heartbeat_timeout, token}, %{timeout_timer: {_timer, token}} = state) do
    state = %{state | timeout_timer: nil}

    cond do
      state.timed_out? ->
        {:noreply, state}

      remaining_timeout(state) == 0 ->
        Temporal.Activity.Cancellation.notify(state.context.cancellation, :timed_out)

        notify(state, %{
          cancellation_requested?: true,
          activity_paused?: false,
          activity_reset?: false,
          cancellation_reason: :timed_out
        })

        {:noreply, %{state | timed_out?: true}}

      true ->
        {:noreply, schedule_timeout_watch(state)}
    end
  end

  def handle_info({:heartbeat_timeout, _stale_token}, state), do: {:noreply, state}

  def handle_info(
        {:DOWN, monitor, :process, owner, _reason},
        %{owner_monitor: monitor, owner: owner} = state
      ) do
    {:stop, :normal, log_and_clear_unobserved(state)}
  end

  @impl true
  def terminate(_reason, state) do
    log_and_clear_unobserved(state)
    :ok
  end

  defp attempt(state, details) do
    result =
      try do
        case record_now(state.context, details) do
          {:ok, response} ->
            status = status(response)

            if status.cancellation_requested? do
              Temporal.Activity.Cancellation.notify(
                state.context.cancellation,
                status.cancellation_reason
              )
            end

            {:ok, status}

          {:error, error} ->
            cond do
              not_found?(error) -> {:ok, gone_status(state)}
              retryable?(error) -> {:transient, error}
              true -> {:failure, {:error, error}}
            end
        end
      catch
        :error, %GRPC.RPCError{} = error ->
          cond do
            not_found?(error) -> {:ok, gone_status(state)}
            retryable?(error) -> {:transient, error}
            true -> {:failure, {:raise, :error, error, __STACKTRACE__}}
          end

        kind, reason ->
          {:failure, {:raise, kind, reason, __STACKTRACE__}}
      end

    attempted_at = System.monotonic_time(:millisecond)
    state = %{state | last_attempt_at: attempted_at}

    state =
      case result do
        {:ok, _status} ->
          %{state | last_success_at: attempted_at} |> schedule_timeout_watch()

        _failure ->
          state
      end

    {result, state}
  end

  defp notify(state, status_or_failure) do
    send(state.owner, {@status_message, self(), status_or_failure})
  end

  defp log_and_clear_unobserved(%{unobserved_failure: nil} = state), do: state

  defp log_and_clear_unobserved(%{unobserved_failure: {_id, failure}} = state) do
    log_nonretryable(state, failure)
    %{state | unobserved_failure: nil}
  end

  defp log_nonretryable(state, failure) do
    Logger.warning(
      "Temporal Activity heartbeat delivery failed with a non-retryable error for " <>
        "#{inspect(Map.get(state.context, :activity_type) || :unknown)}: #{inspect(failure)}"
    )
  end

  defp retain_for_retry(state, details) do
    delay = state.retry_backoff

    state
    |> put_pending(details)
    |> Map.put(:retry_backoff, min(delay * 2, state.max_retry_backoff))
    |> schedule_after(delay)
  end

  defp reset_retry(state), do: %{state | retry_backoff: state.initial_retry_backoff}

  defp put_pending(state, details), do: %{state | pending?: true, pending_details: details}
  defp clear_pending(state), do: %{state | pending?: false, pending_details: nil}

  defp schedule_throttled(%{unobserved_failure: {_id, _failure}} = state), do: state

  defp schedule_throttled(%{pending?: true, timer: nil} = state) do
    attempted_at = state.last_attempt_at || System.monotonic_time(:millisecond)
    delay = max(attempted_at + state.throttle_interval - System.monotonic_time(:millisecond), 0)
    schedule_after(state, delay)
  end

  defp schedule_throttled(state), do: state

  defp schedule_after(%{pending?: true, timer: nil} = state, requested_delay) do
    case remaining_deadline(state.context.deadline) do
      :infinity ->
        start_timer(state, requested_delay)

      remaining when remaining > 0 ->
        start_timer(state, min(requested_delay, remaining))

      _expired ->
        state |> clear_pending() |> reset_retry()
    end
  end

  defp schedule_after(state, _requested_delay), do: state

  defp start_timer(state, delay) do
    token = make_ref()
    timer = Process.send_after(self(), {:heartbeat_timer, token}, delay)
    %{state | timer: {timer, token}}
  end

  defp cancel_timer(%{timer: {timer, _token}} = state) do
    Process.cancel_timer(timer)
    %{state | timer: nil}
  end

  defp cancel_timer(state), do: state

  defp remaining_timeout(state) do
    Enum.min([remaining_deadline(state.context.deadline), remaining_heartbeat_timeout(state)])
  end

  defp remaining_heartbeat_timeout(state) do
    case Duration.to_milliseconds(state.context.heartbeat_timeout || 0) do
      0 ->
        :infinity

      timeout ->
        since = state.last_success_at || state.started_at
        max(since + timeout - System.monotonic_time(:millisecond), 0)
    end
  end

  defp schedule_timeout_watch(%{timed_out?: true} = state), do: state

  defp schedule_timeout_watch(state) do
    state =
      case state.timeout_timer do
        {timer, _token} ->
          Process.cancel_timer(timer)
          %{state | timeout_timer: nil}

        _ ->
          state
      end

    case remaining_timeout(state) do
      :infinity ->
        state

      remaining ->
        token = make_ref()
        # Fire after the deadline and leave the server its configured head start.
        delay = remaining + state.local_timeout_buffer + 1
        timer = Process.send_after(self(), {:heartbeat_timeout, token}, delay)
        %{state | timeout_timer: {timer, token}}
    end
  end

  defp deadline_expired?(state), do: remaining_deadline(state.context.deadline) == 0

  defp remaining_deadline(nil), do: :infinity
  defp remaining_deadline(:infinity), do: :infinity
  defp remaining_deadline(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  defp heartbeat_rpc_timeout(context) do
    case remaining_deadline(context.deadline) do
      :infinity -> context.connection.rpc_timeout
      remaining -> min(context.connection.rpc_timeout, max(remaining, 1))
    end
  end
end
