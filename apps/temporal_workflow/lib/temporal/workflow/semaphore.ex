defmodule Temporal.Workflow.Semaphore do
  @moduledoc """
  A deterministic semaphore for Workflow code.

  Limits how many operations run at once *inside one Workflow* — fanning out to a hundred
  Activities but keeping ten in flight, say. `Task`-based concurrency limits cannot be used here:
  they depend on scheduling order, which is not reproducible, so replay would take a different
  path.

      semaphore = Semaphore.new(10)

      futures =
        Enum.map(orders, fn order ->
          Semaphore.acquire(semaphore, fn ->
            Workflow.start_activity(Process, [order], start_to_close_timeout: {1, :minute})
          end)
        end)

  Waiting is expressed with `Temporal.Workflow.condition/1`, so it participates in the same
  deterministic blocking the rest of the Workflow API uses. Permit state is rebuilt identically on
  every replay because acquisition happens on the deterministic code path — nothing is persisted.
  """

  alias Temporal.Workflow.Runtime

  @enforce_keys [:id, :permits]
  defstruct [:id, :permits]

  @type t :: %__MODULE__{id: term(), permits: pos_integer()}

  @doc "Creates a semaphore allowing `permits` concurrent holders."
  @spec new(pos_integer(), keyword()) :: t()
  def new(permits, options \\ []) when is_integer(permits) and permits > 0 do
    %__MODULE__{
      id: Keyword.get_lazy(options, :id, fn -> Runtime.next_semaphore_id() end),
      permits: permits
    }
  end

  @doc """
  Waits for a permit, runs `fun`, and releases the permit afterwards.

  The permit is released even if `fun` raises, so a failing operation cannot leak capacity.
  """
  @spec acquire(t(), (-> result)) :: result when result: term()
  def acquire(%__MODULE__{} = semaphore, fun) when is_function(fun, 0) do
    Runtime.acquire_semaphore(semaphore)

    try do
      fun.()
    after
      Runtime.release_semaphore(semaphore)
    end
  end

  @doc "Takes a permit only if one is free right now."
  @spec try_acquire(t()) :: boolean()
  def try_acquire(%__MODULE__{} = semaphore), do: Runtime.try_acquire_semaphore(semaphore)

  @doc "Returns a permit taken with `try_acquire/1`."
  @spec release(t()) :: :ok
  def release(%__MODULE__{} = semaphore), do: Runtime.release_semaphore(semaphore)

  @doc "How many permits are currently free."
  @spec available(t()) :: non_neg_integer()
  def available(%__MODULE__{} = semaphore), do: Runtime.semaphore_available(semaphore)
end
