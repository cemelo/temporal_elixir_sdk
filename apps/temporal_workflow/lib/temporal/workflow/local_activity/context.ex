defmodule Temporal.Workflow.LocalActivity.Context do
  @moduledoc """
  Execution metadata for a local Activity attempt.

  A local Activity runs inside the Workflow Task that scheduled it, in a process of its own, and
  is never dispatched to the server. It therefore has no Activity Task, no task token, and no
  server-side heartbeat channel. This context is what a local Activity gets in place of
  `Temporal.Activity.Context`.

  ## Differences from a server Activity context

    * `heartbeat/1` records details for the current attempt only. Nothing is sent to the server,
      and the details are visible to the next attempt through `heartbeat_details/0`. They are
      **not** durable: a local Activity that outlives its Workflow Task loses them.
    * There is no asynchronous completion. `Temporal.Activity.do_not_complete_on_return/0` has no
      local equivalent, because there is no task token for a client to complete.
    * There is no server-driven pause. `cancellation_requested?/0` reflects only the Workflow's own
      cancellation scope, evaluated when the attempt started.

  When a Worker runs the local Activity, a `Temporal.Activity.Context` is also attached so that
  Activity modules written against the server API keep working; its heartbeats are redirected to
  this context and never reach the server.
  """

  @process_key {__MODULE__, :current}

  @enforce_keys [:activity_type, :activity_id, :attempt]
  defstruct [
    :activity_type,
    :activity_id,
    :attempt,
    :namespace,
    :task_queue,
    :workflow_type,
    :workflow_id,
    :run_id,
    :scheduled_time,
    :original_schedule_time,
    :deadline,
    :schedule_to_close_deadline,
    heartbeat_details: [],
    cancellation_requested?: false,
    local?: true
  ]

  @type t :: %__MODULE__{}

  @doc false
  def attach(%__MODULE__{} = context), do: Process.put(@process_key, context)

  @doc false
  def detach, do: Process.delete(@process_key)

  @doc "The context of the local Activity attempt running in this process."
  @spec current!() :: t()
  def current! do
    Process.get(@process_key) ||
      raise "Temporal local Activity API called outside a local Activity execution"
  end

  @doc "Returns the context if one is attached, otherwise `nil`."
  @spec current() :: t() | nil
  def current, do: Process.get(@process_key)

  @doc "1-based attempt number. Increments for every retry of this local Activity."
  @spec attempt() :: pos_integer()
  def attempt, do: current!().attempt

  @doc """
  Records heartbeat details for this attempt.

  Purely local: nothing is sent to the server. The details are handed to the next attempt of the
  same local Activity through `heartbeat_details/0`.
  """
  @spec heartbeat([term()] | term()) :: :ok
  def heartbeat(details \\ []) do
    attach(%{current!() | heartbeat_details: List.wrap(details)})
    :ok
  end

  @doc "Heartbeat details recorded by a previous attempt of this local Activity."
  @spec heartbeat_details() :: [term()]
  def heartbeat_details, do: current!().heartbeat_details || []

  @doc """
  Whether the Workflow's cancellation scope was cancelled when this attempt started.

  A local Activity attempt already in flight is not interrupted; cancellation is observed between
  attempts and by code that polls this function.
  """
  @spec cancellation_requested?() :: boolean()
  def cancellation_requested?, do: current!().cancellation_requested?

  @doc """
  Milliseconds left before this attempt's start-to-close timeout expires.

  Returns `:infinity` when no start-to-close timeout applies to the attempt.
  """
  @spec remaining_time() :: :infinity | non_neg_integer()
  def remaining_time do
    case current!().deadline do
      :infinity -> :infinity
      deadline -> max(deadline - System.monotonic_time(:millisecond), 0)
    end
  end

  @doc """
  Milliseconds left before the whole local Activity's schedule-to-close timeout expires.

  Covers every attempt plus the backoff between them, so it is the budget a retry must fit in.
  """
  @spec remaining_schedule_to_close() :: :infinity | non_neg_integer()
  def remaining_schedule_to_close do
    case current!().schedule_to_close_deadline do
      :infinity -> :infinity
      deadline -> max(deadline - System.monotonic_time(:millisecond), 0)
    end
  end
end
