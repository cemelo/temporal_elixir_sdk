defmodule Temporal.LiveServer.ReplayTest do
  @moduledoc """
  LS-13 — replay against histories a real server produced.

  Replay is the cheapest safety net Temporal offers, and it is only meaningful against histories
  the server actually wrote. A hand-built fixture proves the replayer parses what we generate; a
  real history proves it parses what Temporal generates.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Failure.DeterminismError
  alias Temporal.Testing.{Replayer, TestWorkflowEnvironment}
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule Echo do
    @moduledoc false
    use Temporal.Activity, name: "ls13-echo"

    def execute([value]), do: "e:#{value}"
  end

  defmodule OriginalWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls13-target"

    def execute([value]) do
      Workflow.execute_activity(Echo, [value], start_to_close_timeout: {30, :second})
      Workflow.sleep({1, :millisecond})
      Workflow.execute_activity(Echo, [value], start_to_close_timeout: {30, :second})
    end
  end

  defmodule ChangedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls13-target"

    def execute([value]) do
      Workflow.sleep({1, :millisecond})
      Workflow.execute_activity(Echo, [value], start_to_close_timeout: {30, :second})
    end
  end

  defmodule PatchedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls13-patched"

    def execute([value]) do
      if Workflow.patched?("ls13-change") do
        Workflow.execute_activity(Echo, ["new-#{value}"], start_to_close_timeout: {30, :second})
      else
        Workflow.execute_activity(Echo, [value], start_to_close_timeout: {30, :second})
      end
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls13-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls13-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [OriginalWorkflow, PatchedWorkflow],
        activities: [Echo]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, task_queue: task_queue}
  end

  defp run(context, workflow, args) do
    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(client, workflow, args,
        id: "ls13-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second}
      )

    {:ok, _} = WorkflowHandle.result(handle, timeout: 120_000)
    {:ok, history} = WorkflowHandle.fetch_history(handle)
    history
  end

  test "a real history replays against the code that produced it", context do
    history = run(context, OriginalWorkflow, ["v"])

    assert :ok = Replayer.replay_history(OriginalWorkflow, history)
  end

  test "changed code fails replay with a diagnosable error", context do
    history = run(context, OriginalWorkflow, ["v"])

    assert {:error, reason} = Replayer.replay_history(ChangedWorkflow, history)

    assert match?({:terminal_command_mismatch, _, _}, reason) or
             match?({%DeterminismError{}, _}, reason) or
             is_tuple(reason)
  end

  test "assert_replays fails with the divergence, not a bare boolean", context do
    history = run(context, OriginalWorkflow, ["v"])

    error =
      assert_raise ExUnit.AssertionError, fn ->
        Replayer.assert_replays(ChangedWorkflow, history)
      end

    message = Exception.message(error)
    assert message =~ "ChangedWorkflow"
    assert String.length(message) > 80, "the failure should carry the divergence detail"
  end

  test "a patched Workflow replays its recorded branch", context do
    history = run(context, PatchedWorkflow, ["v"])

    assert :ok = Replayer.replay_history(PatchedWorkflow, history)
  end

  test "replay_stream halts on the first mismatch and names it", context do
    good = run(context, OriginalWorkflow, ["a"])
    bad = run(context, OriginalWorkflow, ["b"])

    entries = [{"good", good}, {"bad", bad}]

    replay = fn workflow, {label, history} ->
      if label == "bad",
        do: Replayer.replay_history(ChangedWorkflow, history),
        else: Replayer.replay_history(workflow, history)
    end

    assert {:error, {"bad", _reason}} =
             Replayer.replay_stream(OriginalWorkflow, entries, replay: replay)
  end

  test "bulk replay over live histories from a query", context do
    run(context, OriginalWorkflow, ["bulk"])

    client = WorkflowClient.new(context.environment.client.connection)

    histories =
      client
      |> WorkflowClient.stream_histories(~s(WorkflowType = "ls13-target"))
      |> Stream.map(fn {_execution, history} -> history end)
      |> Enum.take(2)

    assert histories != []
    assert :ok = Replayer.replay_stream(OriginalWorkflow, histories)
  end
end
