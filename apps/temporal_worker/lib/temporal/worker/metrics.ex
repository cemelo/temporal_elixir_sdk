defmodule Temporal.Worker.Metrics do
  @moduledoc """
  Worker-side telemetry: the source of the `temporal_worker_*`, `temporal_poller_*`,
  `temporal_*_poll_*`, `temporal_worker_task_slots_*` and `temporal_sticky_cache_*` metrics.

  Counters are emitted where the thing happened. Gauges are *not* — they are sampled by
  `Temporal.Worker.Metrics.Collector`, because emitting them from inside `Temporal.Worker.SlotSupplier`
  would run every attached handler inside the process that holds every poller for a task type, and
  one slow reporter would then stall the Worker rather than just lag its dashboard.
  """

  alias Temporal.Common.Telemetry

  @worker_types %{
    workflow: "WorkflowWorker",
    activity: "ActivityWorker",
    local_activity: "LocalActivityWorker",
    nexus: "NexusWorker"
  }

  @poller_types %{
    workflow: "workflow_task",
    workflow_sticky: "sticky_workflow_task",
    activity: "activity_task",
    nexus: "nexus_task"
  }

  @spec worker_type(atom()) :: String.t()
  def worker_type(type), do: Map.get(@worker_types, type, to_string(type))

  @spec worker_types() :: %{atom() => String.t()}
  def worker_types, do: @worker_types

  @spec poller_type(atom(), boolean()) :: String.t()
  def poller_type(:workflow, true), do: @poller_types.workflow_sticky
  def poller_type(type, _sticky?), do: Map.get(@poller_types, type, to_string(type))

  @spec poller_types() :: %{atom() => String.t()}
  def poller_types, do: @poller_types

  @doc "A Workflow Execution reached a terminal state, as seen from the Task that ended it."
  @spec workflow_outcome(map()) :: :ok
  def workflow_outcome(tags), do: Telemetry.execute([:workflow, :outcome], %{count: 1}, tags)

  @doc "Time from a Workflow Execution starting to it reaching a terminal state."
  @spec workflow_endtoend(map(), integer()) :: :ok
  def workflow_endtoend(tags, duration),
    do: Telemetry.execute([:workflow, :endtoend], %{duration: duration}, tags)

  @doc "One Worker of one task type came up."
  @spec worker_start(map()) :: :ok
  def worker_start(tags), do: Telemetry.execute([:worker, :start], %{count: 1}, tags)

  @doc "One poller came up."
  @spec poller_start(map()) :: :ok
  def poller_start(tags), do: Telemetry.execute([:worker, :poller, :start], %{count: 1}, tags)

  @doc """
  How a poll ended: `:empty` (the server had nothing), `:task`, or `:error`.

  One event rather than three, so a handler that only cares about poll rate does not have to
  attach three times.
  """
  @spec poll_outcome(map(), :empty | :task | :error, atom() | nil) :: :ok
  def poll_outcome(tags, outcome, failure_reason \\ nil) do
    Telemetry.execute(
      [:worker, :poll, :outcome],
      %{count: 1},
      tags |> Map.put(:outcome, outcome) |> Map.put(:failure_reason, failure_reason)
    )
  end

  @doc "How long a task sat on the Task Queue before this Worker started it, in native units."
  @spec schedule_to_start(map(), integer()) :: :ok
  def schedule_to_start(tags, duration),
    do: Telemetry.execute([:worker, :task, :schedule_to_start], %{duration: duration}, tags)

  @doc false
  @spec slots(map(), non_neg_integer(), non_neg_integer()) :: :ok
  def slots(tags, available, used),
    do: Telemetry.execute([:worker, :slots], %{available: available, used: used}, tags)

  @doc false
  @spec pollers(map(), non_neg_integer()) :: :ok
  def pollers(tags, count), do: Telemetry.execute([:worker, :pollers], %{count: count}, tags)

  @doc false
  @spec cache_size(map(), non_neg_integer()) :: :ok
  def cache_size(tags, size),
    do: Telemetry.execute([:worker, :cache, :size], %{size: size}, tags)

  @doc "An Activity Task arrived for a type this Worker has no registration for."
  @spec activity_unregistered(map()) :: :ok
  def activity_unregistered(tags),
    do: Telemetry.execute([:activity, :unregistered], %{count: 1}, tags)

  @doc """
  The Worker could not report an Activity's outcome to the server.

  Distinct from `temporal_activity_execution_failed`: the Activity itself may have succeeded. This
  is the Worker failing at its own job, which is why it is a separate metric in every SDK.
  """
  @spec activity_task_error(map(), atom()) :: :ok
  def activity_task_error(tags, failure_reason),
    do:
      Telemetry.execute(
        [:activity, :task_error],
        %{count: 1},
        Map.put(tags, :failure_reason, failure_reason)
      )

  @doc "Scheduled-to-completed latency of a successful Activity, in native units."
  @spec activity_endtoend(map(), integer()) :: :ok
  def activity_endtoend(tags, duration),
    do: Telemetry.execute([:activity, :endtoend], %{duration: duration}, tags)

  @doc """
  Native time units between a `Google.Protobuf.Timestamp` and now.

  Measured against the local clock, so it inherits whatever skew exists between this Worker and the
  server. That is unavoidable for an end-to-end latency and is what the other SDKs do too.
  """
  @spec elapsed_native_since(term()) :: integer() | nil
  def elapsed_native_since(%{seconds: _seconds, nanos: _nanos} = from) do
    now = System.os_time(:nanosecond)
    elapsed_native(from, %{seconds: div(now, 1_000_000_000), nanos: rem(now, 1_000_000_000)})
  end

  def elapsed_native_since(_from), do: nil

  @doc """
  Nanoseconds between two `Google.Protobuf.Timestamp`s, as native time units.

  Native rather than milliseconds so every duration in the metric set converts through the same
  `:unit` option, whether it came from a `:telemetry.span/3` or from the server's own clock.
  """
  @spec elapsed_native(term(), term()) :: integer() | nil
  def elapsed_native(%{seconds: s1, nanos: n1}, %{seconds: s2, nanos: n2}) do
    nanoseconds = (s2 - s1) * 1_000_000_000 + (n2 - n1)

    if nanoseconds >= 0,
      do: System.convert_time_unit(nanoseconds, :nanosecond, :native),
      else: nil
  end

  def elapsed_native(_from, _to), do: nil
end
