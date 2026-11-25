defmodule Temporal.Worker.EagerDispatch do
  @moduledoc """
  Serves tasks the server returns inline with a start request: Workflow Tasks with
  `StartWorkflowExecution`, and Activity Tasks with `StartActivityExecution`.

  Each Worker registers itself under `{namespace, task_queue}` while it runs. A client asking for
  eager start reserves a slot of the matching kind here first; the reservation is what makes the request
  safe, because a task the server hands back must be executed by this VM and cannot be re-delivered
  through the Task Queue.

  Registration lives in a process supervised by the Worker, so a Worker that stops — gracefully or
  by crashing — disappears from the registry without leaving a reservation behind.
  """

  @behaviour Temporal.Client.EagerDispatch

  use GenServer

  require Logger

  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor
  alias Temporal.Worker.Executor.Workflow, as: WorkflowExecutor
  alias Temporal.Worker.SlotSupplier

  @registry Temporal.Worker.EagerRegistry

  @doc false
  def registry, do: @registry

  def start_link(options), do: GenServer.start_link(__MODULE__, options)

  @impl GenServer
  def init(options) do
    namespace = Keyword.fetch!(options, :namespace)
    task_queue = Keyword.fetch!(options, :task_queue)

    entry = %{
      slots: Keyword.fetch!(options, :workflow_slots),
      activity_slots: Keyword.get(options, :activity_slots),
      workflows?: map_size(Keyword.get(options, :workflows, %{})) > 0,
      activities?:
        map_size(Keyword.get(options, :activities, %{})) > 0 and
          Keyword.has_key?(options, :activity_slots),
      tasks: Keyword.fetch!(options, :task_supervisor),
      options: options
    }

    case Registry.register(@registry, {namespace, task_queue}, entry) do
      {:ok, _pid} -> {:ok, entry}
      {:error, reason} -> {:stop, reason}
    end
  end

  @impl Temporal.Client.EagerDispatch
  def reserve(namespace, task_queue) do
    @registry
    |> Registry.lookup({namespace, task_queue})
    |> Enum.find_value(:error, fn {_pid, entry} ->
      slot_info = %{
        type: :workflow,
        task_queue: Keyword.fetch!(entry.options, :task_queue),
        sticky?: false
      }

      with true <- entry.workflows?,
           :ok <- try_acquire(entry.slots, slot_info) do
        {:ok, entry}
      else
        _cannot_serve -> nil
      end
    end)
  rescue
    # No Worker application started in this VM, so there is nothing to dispatch to.
    ArgumentError -> :error
  end

  @impl Temporal.Client.EagerDispatch
  def reserve_activity(namespace, task_queue) do
    @registry
    |> Registry.lookup({namespace, task_queue})
    |> Enum.find_value(:error, fn {_pid, entry} ->
      slot_info = %{
        type: :activity,
        task_queue: Keyword.fetch!(entry.options, :task_queue),
        sticky?: false
      }

      with true <- entry.activities?,
           :ok <- try_acquire(entry.activity_slots, slot_info) do
        {:ok, {:activity, entry}}
      else
        _cannot_serve -> nil
      end
    end)
  rescue
    ArgumentError -> :error
  end

  @impl Temporal.Client.EagerDispatch
  def release({:activity, entry}) do
    SlotSupplier.release(entry.activity_slots, :completed)
    :ok
  end

  def release(entry) do
    SlotSupplier.release(entry.slots, :completed)
    :ok
  end

  @impl Temporal.Client.EagerDispatch
  def dispatch({:activity, entry}, task) do
    case start_activity_task(entry, task) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        SlotSupplier.release(entry.activity_slots, :failed)

        Logger.error(
          "Temporal eagerly dispatched Activity Task could not be started, its slot was " <>
            "returned: #{inspect(reason)}"
        )

        :ok
    end
  end

  def dispatch(entry, task) do
    case start_task(entry, task) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        SlotSupplier.release(entry.slots, :failed)

        Logger.error(
          "Temporal eagerly dispatched Workflow Task could not be started, its slot was " <>
            "returned: #{inspect(reason)}"
        )

        :ok
    end
  end

  # A Worker that is stopping can still be in the registry for a moment after its slot supplier
  # has gone. That Worker cannot serve, which is an answer, not a reason to crash the caller.
  defp try_acquire(slots, slot_info) do
    SlotSupplier.try_acquire(slots, slot_info)
  catch
    :exit, _stopped -> :full
  end

  defp start_activity_task(entry, task) do
    Task.Supervisor.start_child(entry.tasks, fn ->
      SlotSupplier.occupy(entry.activity_slots, monitor?: true)

      try do
        ActivityExecutor.execute(task, entry.options)
        SlotSupplier.release(entry.activity_slots, :completed, occupied?: true)
      catch
        kind, reason ->
          SlotSupplier.release(entry.activity_slots, :failed, occupied?: true)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end)
  catch
    :exit, reason -> {:error, reason}
  end

  defp start_task(entry, task) do
    Task.Supervisor.start_child(entry.tasks, fn ->
      SlotSupplier.occupy(entry.slots, monitor?: true)

      try do
        WorkflowExecutor.execute(task, entry.options)
        SlotSupplier.release(entry.slots, :completed, occupied?: true)
      catch
        kind, reason ->
          SlotSupplier.release(entry.slots, :failed, occupied?: true)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end)
  catch
    :exit, reason -> {:error, reason}
  end
end
