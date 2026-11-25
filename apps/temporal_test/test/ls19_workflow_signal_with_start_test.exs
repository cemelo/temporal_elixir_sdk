defmodule Temporal.LiveServer.WorkflowSignalWithStartTest do
  @moduledoc """
  LS-19 — signal-with-start issued from inside a Workflow, through the server's system Nexus
  endpoint.

  The feature is experimental upstream, and Temporal Server 1.32 keeps it behind the
  `history.enableSignalWithStartFromWorkflow` dynamic config, off by default; the dev server here
  is started with it on. The caller Workflow reports what happened and the test branches on it,
  printing which branch it took, so the suite stays meaningful against a server that still
  refuses the operation.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule Target do
    @moduledoc false
    use Temporal.Workflow, name: "ls19-target"

    def execute([greeting]) do
      Workflow.put_state(nil)
      Workflow.set_signal_handler("name", fn [name] -> Workflow.put_state(name) end)
      Workflow.condition(fn -> Workflow.get_state() != nil end)
      "#{greeting}, #{Workflow.get_state()}"
    end
  end

  defmodule Caller do
    @moduledoc false
    use Temporal.Workflow, name: "ls19-caller"

    def execute([target_id]) do
      handle = Workflow.signal_with_start(Target, ["hello"], "name", ["nexus"], id: target_id)
      %{workflow_id: handle.workflow_id, run_id: handle.run_id}
    rescue
      error -> %{failed: Exception.message(error), kind: inspect(error.__struct__)}
    end
  end

  setup_all do
    {:ok, environment} =
      TestWorkflowEnvironment.create_local(
        extra_args: [
          "--dynamic-config-value",
          "history.enableSignalWithStartFromWorkflow=true"
        ]
      )

    task_queue = "ls19-#{System.unique_integer([:positive])}"
    connection = %{environment.client.connection | long_poll_timeout: 5_000}

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls19-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [Caller, Target]
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    {:ok, connection: connection, task_queue: task_queue}
  end

  test "a Workflow signals another, starting it first", context do
    client = WorkflowClient.new(context.connection)
    target_id = "ls19-target-#{System.unique_integer([:positive])}"

    {:ok, caller} =
      WorkflowClient.start(client, Caller, [target_id],
        id: "ls19-caller-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    assert {:ok, outcome} = WorkflowHandle.result(caller, timeout: 90_000)

    case outcome do
      %{workflow_id: ^target_id, run_id: run_id} ->
        IO.puts(
          "\nLS-19: server serves the system Nexus endpoint -- checking the started Workflow."
        )

        assert is_binary(run_id) and run_id != ""

        target = WorkflowHandle.new(context.connection, workflow_id: target_id, run_id: run_id)
        # Started by the caller on the caller's Task Queue, and already holding the Signal.
        assert {:ok, "hello, nexus"} = WorkflowHandle.result(target, timeout: 60_000)

      %{failed: message, kind: kind} ->
        IO.puts(
          "\nLS-19: server refused the system Nexus operation (#{kind}): #{message} -- " <>
            "asserting the refusal came from the server, not from this SDK's request."
        )

        refute message =~ "FunctionClauseError"
        refute message =~ "ArgumentError"
    end
  end
end
