defmodule Temporal.Worker.SlotSupplier.Policy do
  @moduledoc """
  Decides whether a Worker may take on another task.

  A fixed concurrency limit is a guess made at deploy time about a machine's capacity, and it is
  wrong in both directions: too low wastes the box, too high causes the Worker to accept work it
  cannot finish before timeouts start firing. This behaviour lets the decision be made from live
  signals instead — resource utilisation, queue depth, downstream health — while the surrounding
  GenServer keeps the parts that must not vary: the waiter queue and its monitors.

  Implementations are pure. They receive and return their own state and must not block, because the
  supplier process holds every poller for the Worker's task type.

  Built in: `Temporal.Worker.SlotSupplier.Fixed` (the default) and
  `Temporal.Worker.SlotSupplier.ResourceBased`.
  """

  @typedoc """
  What the slot is for.

  A policy can decide differently per task type — Workflow Tasks are short and latency-sensitive,
  Activities may be long and resource-hungry.
  """
  @type slot_info :: %{
          type: :workflow | :activity | :local_activity | :nexus,
          task_queue: String.t() | nil,
          sticky?: boolean()
        }

  @typedoc """
  How a slot came free.

  Resource-based policies need to distinguish a slot released after normal completion from one
  released because the task crashed or timed out — the latter is evidence of overload.
  """
  @type outcome :: :completed | :failed | :timed_out

  @callback init(options :: keyword()) :: {:ok, state :: term()}
  @callback try_reserve(state :: term(), slot_info()) :: {:ok, term()} | {:full, term()}
  @callback release(state :: term(), outcome()) :: term()

  @doc """
  Reports the policy's own view of its capacity.

  Expected keys:

    * `:limit` — the most slots that may be reserved right now
    * `:reserved` — slots committed, including pollers waiting for a task that has not arrived
    * `:used` — slots actually running a task

  `Temporal.Worker.Metrics.Collector` samples this to publish
  `temporal_worker_task_slots_available` (`limit - reserved`) and `temporal_worker_task_slots_used`
  (`used`). A policy that reports only `:used` — as this behaviour required before the two were
  separated — has `:reserved` defaulted to it, which is the old, over-reporting behaviour.
  """
  @callback status(state :: term()) :: map()

  @doc """
  A reserved slot has been handed a task and is now executing it.

  Optional. Implement it together with `c:vacate/2` to distinguish reserved from used; a policy
  implementing neither is treated as having every reservation occupied.
  """
  @callback occupy(state :: term()) :: term()

  @doc "The counterpart of `c:occupy/1`: the task finished. Optional."
  @callback vacate(state :: term(), outcome()) :: term()

  @optional_callbacks occupy: 1, vacate: 2
end
