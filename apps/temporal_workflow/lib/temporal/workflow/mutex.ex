defmodule Temporal.Workflow.Mutex do
  @moduledoc """
  A deterministic mutual exclusion lock for Workflow code.

  Serialises a critical section within one Workflow — updating shared Workflow state from several
  Signal handlers, for instance, where interleaving would produce a different result depending on
  delivery timing.

      mutex = Mutex.new()

      Workflow.set_signal_handler("adjust", fn amount ->
        Mutex.lock(mutex, fn ->
          Workflow.update_state(&(&1 + amount))
        end)
      end)

  A `Temporal.Workflow.Semaphore` with a single permit, named separately because the intent reads
  differently at the call site.
  """

  alias Temporal.Workflow.Semaphore

  @enforce_keys [:semaphore]
  defstruct [:semaphore]

  @type t :: %__MODULE__{semaphore: Semaphore.t()}

  @doc "Creates an unlocked mutex."
  @spec new(keyword()) :: t()
  def new(options \\ []), do: %__MODULE__{semaphore: Semaphore.new(1, options)}

  @doc "Waits for the lock, runs `fun`, and releases it afterwards — even if `fun` raises."
  @spec lock(t(), (-> result)) :: result when result: term()
  def lock(%__MODULE__{semaphore: semaphore}, fun), do: Semaphore.acquire(semaphore, fun)

  @doc "Takes the lock only if it is free right now."
  @spec try_lock(t()) :: boolean()
  def try_lock(%__MODULE__{semaphore: semaphore}), do: Semaphore.try_acquire(semaphore)

  @doc "Releases a lock taken with `try_lock/1`."
  @spec unlock(t()) :: :ok
  def unlock(%__MODULE__{semaphore: semaphore}), do: Semaphore.release(semaphore)

  @doc "Whether the mutex is currently held."
  @spec locked?(t()) :: boolean()
  def locked?(%__MODULE__{semaphore: semaphore}), do: Semaphore.available(semaphore) == 0
end
