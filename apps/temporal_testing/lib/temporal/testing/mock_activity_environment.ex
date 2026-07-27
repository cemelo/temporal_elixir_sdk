defmodule Temporal.Testing.MockActivityEnvironment do
  @moduledoc """
  Runs Activities in isolation without a Worker or Temporal server.

  The environment installs a real `Temporal.Activity.Context`, captures heartbeats, exposes Activity
  metadata overrides, and can request cancellation while an Activity is running. It is intended for
  fast unit tests; Workflow tests should use `Temporal.Testing.TestWorkflowEnvironment`.

  ## Example

      {:ok, environment} = Temporal.Testing.MockActivityEnvironment.create(attempt: 2)
      :ok = Temporal.Testing.MockActivityEnvironment.subscribe(environment)

      assert {:ok, result} =
               Temporal.Testing.MockActivityEnvironment.run(environment, MyActivity, ["value"])

      assert_receive {:temporal_activity_heartbeat, ^environment, details}
      assert Temporal.Testing.MockActivityEnvironment.heartbeats(environment) == [details]

  `run/3` returns `{:ok, result}`, `{:error, exception}`, or `{:async, task_token}`. To test
  cancellation, run the Activity in a `Task`, call `cancel/2`, and await the task.

  ## Interceptors

  `interceptors:` composes the `:execute_activity` stage around the Activity, exactly as a Worker
  does, so an Activity interceptor can be unit-tested here. The stage sees the same input keys the
  Worker builds — `:module`, `:activity_type`, `:args`, `:info`.

  ## Cancellation

  Each run gets its own cancellation broker, so `Temporal.Activity.Context.on_cancel/1`,
  `cancellation_token/0`, and `with_cancellation/1` behave as they do under a Worker: `cancel/2`
  fires registered callbacks without the Activity having to reach a polling point.
  """

  alias Temporal.Activity.{Cancellation, CancellationDetails, Context}
  alias Temporal.Common.{Duration, Interceptor}

  @enforce_keys [:pid]
  defstruct [:pid]

  @type t :: %__MODULE__{pid: pid()}

  @spec create(keyword()) :: {:ok, t()} | {:error, term()}
  def create(options \\ []) do
    agent_options = Keyword.take(options, [:name])

    case Agent.start_link(fn -> initial_state(options) end, agent_options) do
      {:ok, pid} -> {:ok, %__MODULE__{pid: pid}}
      error -> error
    end
  end

  @spec stop(t()) :: :ok
  def stop(%__MODULE__{pid: pid}), do: Agent.stop(pid)

  @spec subscribe(t(), pid()) :: :ok
  def subscribe(environment, subscriber \\ self()) do
    Agent.update(environment.pid, fn state ->
      %{state | subscribers: MapSet.put(state.subscribers, subscriber)}
    end)
  end

  @spec heartbeats(t()) :: [[term()]]
  def heartbeats(environment), do: Agent.get(environment.pid, &Enum.reverse(&1.heartbeats))

  @spec cancelled?(t()) :: boolean()
  def cancelled?(environment), do: Agent.get(environment.pid, & &1.cancelled?)

  @doc """
  Requests cancellation of the running Activity, with a structured reason.

  Accepts any of the six `Temporal.Activity.CancellationDetails` reasons, a keyword list carrying
  a `:message`, or a details struct:

      MockActivityEnvironment.cancel(env, :worker_shutdown)
      MockActivityEnvironment.cancel(env, reason: :paused, message: "paused by operator")

  Raises on an unrecognised reason. The mock deliberately has no vocabulary of its own — a test
  that passes here must be asserting on a value the real Activity path can actually produce.
  """
  @spec cancel(t(), CancellationDetails.reason() | keyword() | map() | CancellationDetails.t()) ::
          :ok
  def cancel(environment, reason \\ :cancel_requested) do
    details = CancellationDetails.new!(reason)

    {runner, cancellation} =
      Agent.get_and_update(environment.pid, fn state ->
        {{state.runner, state.cancellation}, %{state | cancelled?: true, cancel_reason: details}}
      end)

    Cancellation.notify(cancellation, details)
    if runner, do: send(runner, {:temporal_activity_cancel, details})
    :ok
  end

  @doc "The reason the Activity was cancelled with, or `nil`."
  @spec cancellation_details(t()) :: CancellationDetails.t() | nil
  def cancellation_details(environment) do
    Agent.get(environment.pid, fn
      %{cancelled?: true, cancel_reason: reason} -> reason
      _state -> nil
    end)
  end

  @doc "Clears captured heartbeats and cancellation state between runs."
  @spec reset(t()) :: :ok | {:error, :activity_running}
  def reset(environment) do
    Agent.get_and_update(environment.pid, fn
      %{runner: nil} = state ->
        {:ok, %{state | heartbeats: [], cancelled?: false, cancel_reason: nil}}

      state ->
        {{:error, :activity_running}, state}
    end)
  end

  @spec run(t(), module() | function(), [term()]) ::
          {:ok, term()} | {:error, term()} | {:async, binary()}
  def run(environment, activity, args \\ [])

  def run(%__MODULE__{} = environment, activity, args) when is_list(args) do
    case begin_run(environment) do
      {:ok, options, cancelled?, cancel_reason, cancellation} ->
        context = context(environment, activity, options, cancelled?, cancellation)
        Context.attach(context)

        if cancelled?, do: send(self(), {:temporal_activity_cancel, cancel_reason})

        try do
          {:ok, execute(activity, args, context)}
        rescue
          error -> {:error, error}
        catch
          {:temporal_activity_async, task_token} -> {:async, task_token}
          kind, reason -> {:error, {kind, reason}}
        after
          Context.detach()
          finish_run(environment, cancellation)
        end

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc "Runs one Activity with an automatically managed, one-shot mock environment."
  @spec run(module() | function(), [term()], keyword()) ::
          {:ok, term()} | {:error, term()} | {:async, binary()}
  def run(activity, args, options) when is_list(args) and is_list(options) do
    with {:ok, environment} <- create(options) do
      try do
        run(environment, activity, args)
      after
        stop(environment)
      end
    end
  end

  defp initial_state(options) do
    subscribers =
      options
      |> Keyword.get(:subscribers, [])
      |> List.wrap()
      |> MapSet.new()

    %{
      options: options,
      runner: nil,
      cancellation: nil,
      heartbeats: [],
      cancelled?: Keyword.get(options, :cancellation_requested?, false),
      cancel_reason: Keyword.get(options, :cancel_reason, :requested),
      subscribers: subscribers
    }
  end

  defp begin_run(environment) do
    runner = self()
    {:ok, cancellation} = Cancellation.start(owner: runner)

    result =
      Agent.get_and_update(environment.pid, fn
        %{runner: nil} = state ->
          reply = {:ok, state.options, state.cancelled?, state.cancel_reason, cancellation}
          {reply, %{state | runner: runner, cancellation: cancellation}}

        state ->
          {{:error, :activity_already_running}, state}
      end)

    with {:error, _reason} <- result do
      Cancellation.stop(cancellation)
      result
    end
  end

  defp finish_run(environment, cancellation) do
    runner = self()
    Cancellation.stop(cancellation)

    Agent.update(environment.pid, fn
      %{runner: ^runner} = state -> %{state | runner: nil, cancellation: nil}
      state -> state
    end)
  end

  defp context(environment, activity, options, cancelled?, cancellation) do
    %Context{
      connection: Keyword.get(options, :connection),
      task: Keyword.get(options, :task, %{task_token: Keyword.get(options, :task_token, "mock")}),
      namespace: Keyword.get(options, :namespace, "default"),
      task_queue: Keyword.get(options, :task_queue, "test"),
      identity: Keyword.get(options, :identity, "mock-activity-environment"),
      activity_type: Keyword.get_lazy(options, :activity_type, fn -> activity_type(activity) end),
      activity_id: Keyword.get(options, :activity_id, "activity-1"),
      workflow_type: Keyword.get(options, :workflow_type, "workflow"),
      workflow_id: Keyword.get(options, :workflow_id, "workflow-1"),
      run_id: Keyword.get(options, :run_id, "run-1"),
      attempt: Keyword.get(options, :attempt, 1),
      scheduled_time: Keyword.get(options, :scheduled_time),
      started_time: Keyword.get(options, :started_time),
      deadline: deadline(options),
      heartbeat_details: Keyword.get(options, :heartbeat_details, []),
      heartbeat_handler: fn details -> capture_heartbeat(environment, details) end,
      cancellation: cancellation,
      cancellation_requested?: cancelled?,
      activity_paused?: Keyword.get(options, :activity_paused?, false),
      interceptors: Keyword.get(options, :interceptors, []),
      is_local?: Keyword.get(options, :is_local?, false),
      retry_policy: Keyword.get(options, :retry_policy),
      priority: Keyword.get(options, :priority),
      headers: Keyword.get(options, :headers, %{}),
      schedule_to_close_timeout: Keyword.get(options, :schedule_to_close_timeout),
      start_to_close_timeout: Keyword.get(options, :start_to_close_timeout),
      heartbeat_timeout: Keyword.get(options, :heartbeat_timeout),
      current_attempt_scheduled_time: Keyword.get(options, :current_attempt_scheduled_time)
    }
  end

  defp capture_heartbeat(environment, details) do
    runner = self()

    Agent.get_and_update(environment.pid, fn
      %{runner: ^runner} = state ->
        Enum.each(state.subscribers, fn subscriber ->
          send(subscriber, {:temporal_activity_heartbeat, environment, details})
        end)

        reply = if state.cancelled?, do: {:cancel, state.cancel_reason}, else: :ok
        {reply, %{state | heartbeats: [details | state.heartbeats]}}

      state ->
        error = RuntimeError.exception("mock Activity is not registered with its environment")
        {{:error, error}, state}
    end)
  end

  defp execute(activity, args, context) do
    input = %{
      module: activity,
      activity_type: context.activity_type,
      args: args,
      info: context
    }

    Interceptor.call(context.interceptors, :execute_activity, input, fn input ->
      invoke(input.module, input.args, input.info)
    end)
  end

  defp invoke(activity, args, context) when is_function(activity, 2),
    do: activity.(args, context)

  defp invoke(activity, args, _context) when is_function(activity, 1), do: activity.(args)

  defp invoke(activity, args, context) when is_atom(activity) do
    cond do
      function_exported?(activity, :execute, 2) -> activity.execute(args, context)
      function_exported?(activity, :execute, 1) -> activity.execute(args)
      true -> raise UndefinedFunctionError, module: activity, function: :execute, arity: 1
    end
  end

  defp invoke(activity, _args, _context) do
    raise ArgumentError, "expected an Activity module or function, got: #{inspect(activity)}"
  end

  defp activity_type(activity) when is_atom(activity) do
    if function_exported?(activity, :__temporal_activity_type__, 0),
      do: activity.__temporal_activity_type__(),
      else: inspect(activity)
  end

  defp activity_type(activity), do: inspect(activity)

  defp deadline(options) do
    case Keyword.get(options, :deadline) do
      nil ->
        case Keyword.get(options, :start_to_close_timeout) do
          nil -> :infinity
          timeout -> System.monotonic_time(:millisecond) + Duration.to_milliseconds(timeout)
        end

      deadline ->
        deadline
    end
  end
end
