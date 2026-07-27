defmodule Temporal.LiveServer.UpdatesTest do
  @moduledoc """
  LS-10 — Workflow Updates against a real server.

  TypeScript's largest live file. Updates are where validators, handler lifetime, and completion
  ordering interact, and every one of those is a server-side protocol behaviour.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.{WorkflowHandle, WorkflowUpdateHandle}
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule UpdateWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls10-updates"

    def execute(_args) do
      Workflow.put_state(%{total: 0, log: []})

      Workflow.set_update_handler("add", &handle_add/1, validator: &validate_add/1)
      Workflow.set_update_handler("info", fn _args -> Workflow.current_update_info() end)
      Workflow.set_signal_handler("finish", fn _ -> Workflow.put_state(:done) end)

      Workflow.condition(fn -> Workflow.get_state() == :done end)
      :finished
    end

    defp validate_add([amount]) when is_integer(amount) and amount > 0, do: :ok
    defp validate_add([amount]), do: raise(ArgumentError, "bad amount: #{inspect(amount)}")

    defp handle_add([amount]) do
      state = Workflow.get_state()
      total = state.total + amount
      Workflow.put_state(%{state | total: total})
      total
    end
  end

  defmodule GatedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls10-gated"

    def execute(_args) do
      Workflow.put_state(:running)

      Workflow.set_update_handler("slow", fn _args ->
        Workflow.sleep({50, :millisecond})
        :slow_done
      end)

      Workflow.set_signal_handler("stop", fn _ -> Workflow.put_state(:stopping) end)

      Workflow.condition(fn -> Workflow.get_state() == :stopping end)
      Workflow.condition(&Workflow.all_handlers_finished?/0)
      :clean
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls10-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls10-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [UpdateWorkflow, GatedWorkflow]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, task_queue: task_queue}
  end

  defp start(context, workflow) do
    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(client, workflow, [],
        id: "ls10-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second}
      )

    handle
  end

  test "an Update runs and returns its result", context do
    handle = start(context, UpdateWorkflow)

    assert {:ok, 5} = WorkflowHandle.execute_update(handle, "add", [5])
    assert {:ok, 12} = WorkflowHandle.execute_update(handle, "add", [7])

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "a validator rejects before the handler runs", context do
    handle = start(context, UpdateWorkflow)

    assert {:error, _reason} = WorkflowHandle.execute_update(handle, "add", [-1])

    assert {:ok, 3} = WorkflowHandle.execute_update(handle, "add", [3])

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "current_update_info/0 identifies the Update being served", context do
    handle = start(context, UpdateWorkflow)

    assert {:ok, info} = WorkflowHandle.execute_update(handle, "info", [])
    assert info.name == "info"
    assert is_binary(info.id)

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "start_update returns a handle whose result can be awaited separately", context do
    handle = start(context, UpdateWorkflow)

    assert {:ok, update_handle} = WorkflowHandle.start_update(handle, "add", [4])
    assert {:ok, 4} = WorkflowUpdateHandle.result(update_handle, timeout: 60_000)

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "an Update handle can be re-obtained by id", context do
    handle = start(context, UpdateWorkflow)

    assert {:ok, update_handle} = WorkflowHandle.start_update(handle, "add", [9])
    assert {:ok, 9} = WorkflowUpdateHandle.result(update_handle, timeout: 60_000)

    refetched = WorkflowHandle.get_update_handle(handle, update_handle.update_id)
    assert {:ok, 9} = WorkflowUpdateHandle.result(refetched, timeout: 60_000)

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "all_handlers_finished? gates completion on an in-flight Update", context do
    handle = start(context, GatedWorkflow)

    assert {:ok, update_handle} = WorkflowHandle.start_update(handle, "slow", [])
    WorkflowHandle.signal(handle, "stop")

    assert {:ok, :slow_done} = WorkflowUpdateHandle.result(update_handle, timeout: 60_000)
    assert {:ok, :clean} = WorkflowHandle.result(handle, timeout: 90_000)
  end

  test "update_with_start starts the Workflow and runs the Update in one call", context do
    client = WorkflowClient.new(context.environment.client.connection)

    result =
      WorkflowClient.start_update_with_start(
        client,
        UpdateWorkflow,
        [],
        "add",
        [11],
        id: "ls10-uws-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second},
        wait_for_stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
      )

    assert {:ok, {workflow_handle, update_handle}} = result
    assert {:ok, 11} = WorkflowUpdateHandle.result(update_handle, timeout: 60_000)

    WorkflowHandle.signal(workflow_handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(workflow_handle, timeout: 90_000)
  end

  test "an unknown Update name is rejected", context do
    handle = start(context, UpdateWorkflow)

    assert {:error, _reason} = WorkflowHandle.execute_update(handle, "nope", [])

    WorkflowHandle.signal(handle, "finish")
    assert {:ok, :finished} = WorkflowHandle.result(handle, timeout: 90_000)
  end
end
