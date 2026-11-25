defmodule Temporal.LiveServer.ExternalStorageTest do
  @moduledoc """
  LS-17 — external storage for large payloads, end to end against a real server.

  Every hop that carries a payload is exercised with a value above the threshold: the Workflow
  input written by the client, the Activity input and the Workflow result written by the Workflow
  Worker, and the Activity result written by the Activity Worker. Event History must hold only
  references, and every reader must get the original value back.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Common.ExternalStorage
  alias Temporal.Common.ExternalStorage.Driver.Memory
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  @table :ls17_external_storage

  defmodule DoubleActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls17-double"

    def execute([blob]), do: blob <> blob
  end

  defmodule BlobWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls17-external-storage"

    def execute([blob]) do
      doubled =
        Workflow.execute_activity(DoubleActivity, [blob], start_to_close_timeout: {10, :second})

      %{input_size: byte_size(blob), doubled: doubled}
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls17-#{System.unique_integer([:positive])}"

    storage =
      ExternalStorage.new(drivers: [{Memory, table: @table}], payload_size_threshold: 1_024)

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        external_storage: storage
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls17-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [BlobWorkflow],
        activities: [DoubleActivity]
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    {:ok, connection: connection, plain: environment.client.connection, task_queue: task_queue}
  end

  defp events(handle) do
    {:ok, history} = WorkflowHandle.fetch_history(handle)
    if is_list(history), do: history, else: history.events
  end

  defp attributes(events, tag) do
    Enum.find_value(events, fn
      %{attributes: {^tag, attrs}} -> attrs
      _ -> nil
    end)
  end

  test "large payloads travel as references and read back as the original values", context do
    blob = :crypto.strong_rand_bytes(8_192)
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, BlobWorkflow, [blob],
        id: "ls17-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    assert {:ok, result} = WorkflowHandle.result(handle, timeout: 60_000)
    assert result.input_size == 8_192
    assert result.doubled == blob <> blob

    events = events(handle)

    started = attributes(events, :workflow_execution_started_event_attributes)
    scheduled = attributes(events, :activity_task_scheduled_event_attributes)
    activity_done = attributes(events, :activity_task_completed_event_attributes)
    completed = attributes(events, :workflow_execution_completed_event_attributes)

    for {where, payloads} <- [
          {"Workflow input", started.input.payloads},
          {"Activity input", scheduled.input.payloads},
          {"Activity result", activity_done.result.payloads},
          {"Workflow result", completed.result.payloads}
        ],
        payload <- payloads do
      assert ExternalStorage.reference?(payload), "#{where} was written inline"
      assert byte_size(payload.data) < 1_024
    end

    assert Memory.count(table: @table) > 0
  end

  test "a small payload stays inline", context do
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, BlobWorkflow, ["tiny"],
        id: "ls17-small-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    assert {:ok, %{doubled: "tinytiny"}} = WorkflowHandle.result(handle, timeout: 60_000)

    started = attributes(events(handle), :workflow_execution_started_event_attributes)
    refute Enum.any?(started.input.payloads, &ExternalStorage.reference?/1)
  end

  test "a client without storage is told why it cannot read the result", context do
    blob = :crypto.strong_rand_bytes(4_096)
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, BlobWorkflow, [blob],
        id: "ls17-unconfigured-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    assert {:ok, _result} = WorkflowHandle.result(handle, timeout: 60_000)

    plain =
      WorkflowHandle.new(context.plain, workflow_id: handle.workflow_id, run_id: handle.run_id)

    assert_raise ExternalStorage.NotConfiguredError, fn ->
      WorkflowHandle.result(plain, timeout: 60_000)
    end
  end
end
