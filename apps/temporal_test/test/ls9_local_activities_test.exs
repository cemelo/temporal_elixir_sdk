defmodule Temporal.LiveServer.LocalActivitiesTest do
  @moduledoc """
  LS-9 — concurrent Local Activities against a real server.

  The unit test proves overlap and command ordering in-process. What it cannot prove is that the
  markers the concurrent implementation emits are accepted by the server and replay correctly on a
  later Workflow Task.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.{Replayer, TestWorkflowEnvironment}
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule Echo do
    @moduledoc false
    use Temporal.Activity, name: "ls9-echo"

    def execute([value]), do: "e#{value}"
  end

  defmodule Flaky do
    @moduledoc false
    use Temporal.Activity, name: "ls9-flaky"

    def execute([key]) do
      count = :persistent_term.get({__MODULE__, key}, 0)
      :persistent_term.put({__MODULE__, key}, count + 1)

      if count < 1, do: raise("transient"), else: "recovered"
    end
  end

  defmodule FanOutWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls9-fanout"

    def execute([count]) do
      1..count
      |> Enum.map(
        &Workflow.start_local_activity(Echo, [&1],
          start_to_close_timeout: {10, :second},
          retry_policy: [maximum_attempts: 1]
        )
      )
      |> Enum.map_join(",", &Workflow.await/1)
    end
  end

  defmodule MixedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls9-mixed"

    def execute([value]) do
      a = Workflow.start_local_activity(Echo, [1], local_opts())
      Workflow.execute_activity(Echo, [value], start_to_close_timeout: {30, :second})
      b = Workflow.start_local_activity(Echo, [2], local_opts())
      Workflow.sleep({1, :millisecond})
      c = Workflow.start_local_activity(Echo, [3], local_opts())

      Enum.join([Workflow.await(a), Workflow.await(b), Workflow.await(c)], ",")
    end

    defp local_opts,
      do: [start_to_close_timeout: {10, :second}, retry_policy: [maximum_attempts: 1]]
  end

  defmodule RetryWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls9-retry"

    def execute([key]) do
      Workflow.execute_local_activity(Flaky, [key],
        start_to_close_timeout: {10, :second},
        retry_policy: [maximum_attempts: 5, initial_interval: {10, :millisecond}]
      )
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls9-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls9-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [FanOutWorkflow, MixedWorkflow, RetryWorkflow],
        activities: [Echo, Flaky]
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
        id: "ls9-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second}
      )

    {handle, WorkflowHandle.result(handle, timeout: 120_000)}
  end

  test "a concurrent fan-out returns results in call order", context do
    {_handle, result} = run(context, FanOutWorkflow, [8])

    assert {:ok, "e1,e2,e3,e4,e5,e6,e7,e8"} = result
  end

  test "markers interleaved with real commands replay correctly", context do
    {handle, result} = run(context, MixedWorkflow, ["x"])

    assert {:ok, "e1,e2,e3"} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(MixedWorkflow, history)
  end

  test "a fan-out history replays deterministically", context do
    {handle, {:ok, _}} = run(context, FanOutWorkflow, [6])

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(FanOutWorkflow, history)
  end

  test "a retried Local Activity records its final outcome once", context do
    key = "ls9-#{System.unique_integer([:positive])}"
    {handle, result} = run(context, RetryWorkflow, [key])

    assert {:ok, "recovered"} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(RetryWorkflow, history)

    markers =
      Enum.count(history, fn
        %{attributes: {:marker_recorded_event_attributes, _}} -> true
        _ -> false
      end)

    assert markers == 1, "expected one marker for the retried Local Activity, got #{markers}"
  end
end
