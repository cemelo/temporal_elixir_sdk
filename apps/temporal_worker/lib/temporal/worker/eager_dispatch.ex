defmodule Temporal.Worker.EagerDispatch do
  @moduledoc """
  Serves Workflow Tasks the server returns inline with `StartWorkflowExecution`.

  Each Worker registers itself under `{namespace, task_queue}` while it runs. A client asking for
  eager start reserves a Workflow Task slot here first; the reservation is what makes the request
  safe, because a task the server hands back must be executed by this VM and cannot be re-delivered
  through the Task Queue.

  Registration lives in a process supervised by the Worker, so a Worker that stops — gracefully or
  by crashing — disappears from the registry without leaving a reservation behind.
  """

  @behaviour Temporal.Client.EagerDispatch

  use GenServer

  require Logger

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

      case SlotSupplier.try_acquire(entry.slots, slot_info) do
        :ok -> {:ok, entry}
        :full -> nil
      end
    end)
  rescue
    # No Worker application started in this VM, so there is nothing to dispatch to.
    ArgumentError -> :error
  end

  @impl Temporal.Client.EagerDispatch
  def release(entry) do
    SlotSupplier.release(entry.slots, :completed)
    :ok
  end

  @impl Temporal.Client.EagerDispatch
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
