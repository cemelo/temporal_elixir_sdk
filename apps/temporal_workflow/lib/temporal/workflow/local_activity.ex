defmodule Temporal.Workflow.LocalActivity do
  @moduledoc false

  alias Temporal.Common.{Duration, Metrics, RetryPolicy, Telemetry}
  alias Temporal.Failure.{ApplicationError, CancelledError, TimeoutError}
  alias Temporal.Workflow.LocalActivity.Context

  @default_initial_interval 1_000
  @default_backoff_coefficient 2.0
  @default_maximum_interval_multiplier 100

  @default_local_retry_threshold 60_000

  # Leave time in the Workflow Task to run the next attempt and report commands.
  @task_budget_fraction 0.8

  @doc """
  Runs a local Activity from `start_attempt` until it reaches an outcome the Workflow can record.

  Returns `{:completed, result, attempts}`, `{:failed, error, attempts}`,
  `{:cancelled, details, attempts}`, or `{:backoff, attempt, milliseconds}`.

  `:backoff` is not a failure. It means the next retry is further away than this Workflow Task can
  wait for, so the Workflow should record a timer and call this again with the next attempt number
  once it fires. Sleeping it here instead would run past the Task's deadline — see `maybe_retry/5`.
  """
  def run(request, hooks, start_attempt \\ 1) do
    slot = hold_slot(hooks)
    started = System.monotonic_time()

    try do
      outcome = attempt(request, hooks, start_attempt)
      report(request, outcome, started, start_attempt)
      outcome
    after
      send(slot, {:temporal_slot_done, self()})
    end
  end

  defp report(_request, {:backoff, _attempt, _ms}, _started, _start_attempt), do: :ok

  defp report(request, outcome, started, start_attempt) do
    duration = System.monotonic_time() - started

    failure_reason =
      case outcome do
        {:failed, error, _attempts} -> Metrics.failure_reason(error)
        _outcome -> nil
      end

    tags = %{
      temporal_namespace: request.namespace,
      temporal_task_queue: request.task_queue,
      temporal_activity_type: request.activity_type,
      temporal_workflow_type: request.workflow_type,
      outcome: elem(outcome, 0),
      failure_reason: failure_reason
    }

    Telemetry.execute([:local_activity, :execute, :stop], %{duration: duration}, tags)

    # A resumed retry has already lost earlier elapsed time at the Workflow Task boundary.
    if elem(outcome, 0) == :completed and start_attempt == 1 do
      Telemetry.execute([:local_activity, :endtoend], %{duration: duration}, tags)
    end
  end

  # The holder releases the slot even if the Workflow process is killed.
  defp hold_slot(hooks) do
    acquire = Map.get(hooks, :acquire, fn -> :ok end)
    release = Map.get(hooks, :release, fn -> :ok end)
    owner = self()

    holder =
      spawn(fn ->
        owner_ref = Process.monitor(owner)
        acquire.()
        send(owner, {:temporal_slot_held, self()})

        receive do
          {:temporal_slot_done, ^owner} -> :ok
          {:DOWN, ^owner_ref, :process, _pid, _reason} -> :ok
        end

        release.()
      end)

    holder_ref = Process.monitor(holder)

    receive do
      {:temporal_slot_held, ^holder} ->
        Process.demonitor(holder_ref, [:flush])
        holder

      {:DOWN, ^holder_ref, :process, ^holder, reason} ->
        exit(reason)
    end
  end

  @doc """
  Validates local Activity options and resolves them to effective values.

  Mirrors Temporal's requirement that a local Activity bound its own execution: at least one of
  `:start_to_close_timeout` and `:schedule_to_close_timeout` must be given, otherwise a failing
  Activity could retry for the lifetime of the Workflow Task.
  """
  def options!(options) do
    start_to_close = timeout_option!(options, :start_to_close_timeout)
    schedule_to_close = timeout_option!(options, :schedule_to_close_timeout)

    if is_nil(start_to_close) and is_nil(schedule_to_close) do
      raise ArgumentError,
            "local Activities require :start_to_close_timeout or :schedule_to_close_timeout"
    end

    %{
      start_to_close_timeout: start_to_close,
      schedule_to_close_timeout: schedule_to_close,
      local_retry_threshold:
        timeout_option!(options, :local_retry_threshold) || @default_local_retry_threshold,
      retry_policy: retry_policy(Keyword.get(options, :retry_policy))
    }
  end

  defp timeout_option!(options, key) do
    case Keyword.get(options, key) do
      nil -> nil
      value -> Duration.to_milliseconds(value)
    end
  end

  defp retry_policy(nil), do: retry_policy(%{})
  defp retry_policy(%RetryPolicy{} = policy), do: policy |> Map.from_struct() |> retry_policy()
  defp retry_policy(options) when is_list(options), do: options |> Map.new() |> retry_policy()

  defp retry_policy(options) when is_map(options) do
    initial =
      case Map.get(options, :initial_interval) do
        nil -> @default_initial_interval
        value -> Duration.to_milliseconds(value)
      end

    %{
      initial_interval: initial,
      backoff_coefficient: Map.get(options, :backoff_coefficient) || @default_backoff_coefficient,
      maximum_interval:
        case Map.get(options, :maximum_interval) do
          nil -> initial * @default_maximum_interval_multiplier
          value -> Duration.to_milliseconds(value)
        end,
      maximum_attempts: Map.get(options, :maximum_attempts) || 0,
      non_retryable_error_types: Map.get(options, :non_retryable_error_types) || []
    }
  end

  defp attempt(request, hooks, attempt, heartbeat_details \\ []) do
    {outcome, heartbeat_details} = invoke(request, hooks, attempt, heartbeat_details)

    case outcome do
      {:ok, result} ->
        {:completed, result, attempt}

      {:cancelled, details} ->
        {:cancelled, details, attempt}

      {:error, error} ->
        maybe_retry(request, hooks, attempt, error, heartbeat_details)
    end
  end

  defp maybe_retry(request, hooks, attempt, error, heartbeat_details) do
    policy = request.retry_policy
    backoff = backoff(policy, attempt)

    cond do
      not retryable?(error, policy) ->
        {:failed, error, attempt}

      policy.maximum_attempts > 0 and attempt >= policy.maximum_attempts ->
        {:failed, error, attempt}

      request.cancellation_requested.() ->
        {:cancelled, [], attempt}

      (case request.schedule_to_close_deadline do
         :infinity -> true
         deadline -> deadline - System.monotonic_time(:millisecond) > backoff
       end) == false ->
        {:failed, schedule_to_close_expired(error), attempt}

      backoff >
          min(
            Map.get(request, :local_retry_threshold) || @default_local_retry_threshold,
            task_budget_remaining(request)
          ) ->
        {:backoff, attempt, backoff}

      true ->
        # Short backoffs stay in the task; longer ones become durable Workflow timers.
        Process.sleep(backoff)
        attempt(request, hooks, attempt + 1, heartbeat_details)
    end
  end

  defp task_budget_remaining(%{workflow_task_deadline: :infinity}), do: :infinity

  defp task_budget_remaining(%{workflow_task_deadline: deadline}) do
    remaining = max(deadline - System.monotonic_time(:millisecond), 0)
    trunc(remaining * @task_budget_fraction)
  end

  defp task_budget_remaining(_request), do: :infinity

  defp schedule_to_close_expired(cause) do
    %TimeoutError{
      message: "local Activity schedule-to-close timeout elapsed",
      timeout_type: :TIMEOUT_TYPE_SCHEDULE_TO_CLOSE,
      cause: cause
    }
  end

  defp retryable?(%CancelledError{}, _policy), do: false
  defp retryable?(%ApplicationError{non_retryable: true}, _policy), do: false

  defp retryable?(error, policy) do
    to_string(error_type(error)) not in Enum.map(policy.non_retryable_error_types, &to_string/1)
  end

  defp error_type(%ApplicationError{type: type}), do: type
  defp error_type(%module{}), do: inspect(module)
  defp error_type(_error), do: "Error"

  @doc false
  @spec backoff_for(map(), pos_integer()) :: non_neg_integer()
  def backoff_for(policy, attempt), do: backoff(policy, attempt)

  defp backoff(policy, attempt) do
    interval = policy.initial_interval * :math.pow(policy.backoff_coefficient, attempt - 1)
    interval |> round() |> min(policy.maximum_interval) |> max(0)
  end

  defp invoke(request, hooks, attempt, heartbeat_details) do
    context = context(request, attempt, heartbeat_details)
    timeout = attempt_timeout(request)
    parent = self()

    # Isolating the attempt lets its deadline be enforced without killing the Workflow.
    {pid, monitor} =
      spawn_monitor(fn ->
        send(parent, {:temporal_local_activity, self(), execute(request, context, hooks)})
      end)

    reap_when_orphaned(pid)

    receive do
      {:temporal_local_activity, ^pid, {outcome, details}} ->
        Process.demonitor(monitor, [:flush])
        {outcome, details}

      {:DOWN, ^monitor, :process, ^pid, reason} ->
        {{:error,
          %ApplicationError{
            message: "local Activity process exited: #{Exception.format_exit(reason)}",
            type: "LocalActivityProcessExit"
          }}, heartbeat_details}
    after
      timeout ->
        Process.exit(pid, :kill)

        receive do
          {:DOWN, ^monitor, :process, ^pid, _reason} -> :ok
        after
          5_000 -> :ok
        end

        {{:error,
          %TimeoutError{
            message: "local Activity start-to-close timeout elapsed",
            timeout_type: :TIMEOUT_TYPE_START_TO_CLOSE
          }}, heartbeat_details}
    end
  end

  # Kill the unlinked attempt if its waiting Workflow process dies.
  defp reap_when_orphaned(child) do
    waiter = self()

    spawn(fn ->
      waiter_ref = Process.monitor(waiter)
      child_ref = Process.monitor(child)

      receive do
        {:DOWN, ^waiter_ref, :process, _pid, _reason} -> Process.exit(child, :kill)
        {:DOWN, ^child_ref, :process, _pid, _reason} -> :ok
      end
    end)
  end

  defp execute(request, context, hooks) do
    Context.attach(context)

    teardown =
      case Map.get(hooks, :setup) do
        nil -> fn -> :ok end
        setup when is_function(setup, 1) -> setup.(context) || fn -> :ok end
      end

    outcome =
      try do
        result =
          case Map.get(hooks, :invoke) do
            invoke when is_function(invoke, 3) ->
              # The Worker hook routes local Activities through inbound interceptors.
              invoke.(request.module, request.args, context)

            _absent ->
              apply_activity(request.module, request.args, context)
          end

        {:ok, result}
      catch
        :error, %CancelledError{details: details} -> {:cancelled, details}
        :error, reason -> {:error, normalize(reason, __STACKTRACE__)}
        :throw, value -> {:error, normalize({:nocatch, value}, __STACKTRACE__)}
        :exit, reason -> {:error, normalize({:exit, reason}, __STACKTRACE__)}
      after
        teardown.()
      end

    details = Context.current!().heartbeat_details || []
    Context.detach()
    {outcome, details}
  end

  defp apply_activity(module, args, context) when is_atom(module) do
    cond do
      function_exported?(module, :execute, 2) -> module.execute(args, context)
      function_exported?(module, :execute, 1) -> module.execute(args)
      is_function(module) -> raise ArgumentError, "expected a module"
      true -> raise UndefinedFunctionError, module: module, function: :execute, arity: 1
    end
  end

  defp apply_activity(fun, args, _context) when is_function(fun, 1), do: fun.(args)

  defp normalize(%_{} = error, _stacktrace) do
    if is_exception(error), do: error, else: application_error(inspect(error))
  end

  defp normalize({:nocatch, value}, _stacktrace),
    do: application_error("uncaught throw: #{inspect(value)}", "Throw")

  defp normalize({:exit, reason}, _stacktrace),
    do: application_error("exited: #{inspect(reason)}", "Exit")

  defp normalize(reason, _stacktrace), do: application_error(inspect(reason))

  defp application_error(message, type \\ "ApplicationError"),
    do: %ApplicationError{message: message, type: type}

  defp attempt_timeout(%{start_to_close_timeout: nil, schedule_to_close_deadline: :infinity}),
    do: :infinity

  defp attempt_timeout(%{start_to_close_timeout: nil} = request),
    do: max(request.schedule_to_close_deadline - System.monotonic_time(:millisecond), 0)

  defp attempt_timeout(%{schedule_to_close_deadline: :infinity} = request),
    do: request.start_to_close_timeout

  defp attempt_timeout(request) do
    remaining = max(request.schedule_to_close_deadline - System.monotonic_time(:millisecond), 0)
    min(request.start_to_close_timeout, remaining)
  end

  defp context(request, attempt, heartbeat_details) do
    %Context{
      heartbeat_details: heartbeat_details,
      activity_type: request.activity_type,
      activity_id: request.activity_id,
      attempt: attempt,
      namespace: request.namespace,
      task_queue: request.task_queue,
      workflow_type: request.workflow_type,
      workflow_id: request.workflow_id,
      run_id: request.run_id,
      scheduled_time: request.scheduled_time,
      original_schedule_time: request.original_schedule_time,
      deadline:
        case attempt_timeout(request) do
          :infinity -> :infinity
          timeout -> System.monotonic_time(:millisecond) + timeout
        end,
      schedule_to_close_deadline: request.schedule_to_close_deadline,
      cancellation_requested?: request.cancellation_requested.()
    }
  end
end
