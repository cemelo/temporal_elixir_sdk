defmodule Temporal.LiveServer.DeterminismTest do
  @moduledoc """
  LS-14 — determinism sources against a real history.

  The seeded-process-randomness change is the one that most needs this: it makes a bare
  `:rand.uniform/0` replay-stable, and the only way to show that is to replay a history the server
  wrote and check the code reaches the same values.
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
    use Temporal.Activity, name: "ls14-echo"

    def execute([value]), do: value
  end

  defmodule RandomWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls14-random"

    def execute(_args) do
      sanctioned = Workflow.random(1_000)
      bare = :rand.uniform(1_000)
      picked = Enum.random(1..1_000)

      Workflow.execute_activity(Echo, ["forces-a-second-task"],
        start_to_close_timeout: {30, :second}
      )

      "#{sanctioned}-#{bare}-#{picked}"
    end
  end

  defmodule UuidWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls14-uuid"

    def execute(_args) do
      id = Workflow.uuid4()

      Workflow.execute_activity(Echo, ["forces-a-second-task"],
        start_to_close_timeout: {30, :second}
      )

      "#{id}"
    end
  end

  defmodule TimeWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls14-time"

    def execute(_args) do
      first = Workflow.now()

      Workflow.execute_activity(Echo, ["forces-a-second-task"],
        start_to_close_timeout: {30, :second}
      )

      second = Workflow.now()

      if second >= first, do: :monotonic, else: :went_backwards
    end
  end

  defmodule SignalRaceWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls14-signal-race"

    def execute(_args) do
      Workflow.put_state([])
      Workflow.set_signal_handler("add", fn [v] -> Workflow.update_state(&[v | &1]) end)

      Workflow.set_signal_handler("stop", fn _ ->
        Workflow.put_state({:stop, Workflow.get_state()})
      end)

      Workflow.condition(fn -> match?({:stop, _}, Workflow.get_state()) end)
      {:stop, received} = Workflow.get_state()
      Enum.reverse(received)
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls14-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls14-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [RandomWorkflow, UuidWorkflow, TimeWorkflow, SignalRaceWorkflow],
        activities: [Echo],
        sticky_execution: false
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, task_queue: task_queue}
  end

  defp run(context, workflow, args \\ []) do
    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(client, workflow, args,
        id: "ls14-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second}
      )

    {handle, WorkflowHandle.result(handle, timeout: 120_000)}
  end

  test "seeded randomness survives replay across a real task boundary", context do
    {handle, result} = run(context, RandomWorkflow)

    assert {:ok, value} = result
    assert [_sanctioned, _bare, _picked] = String.split(value, "-")

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(RandomWorkflow, history)
  end

  test "uuid4 is stable across replay", context do
    {handle, result} = run(context, UuidWorkflow)

    assert {:ok, id} = result
    assert String.length(id) == 36

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(UuidWorkflow, history)
  end

  test "Workflow time never goes backwards across tasks", context do
    {handle, result} = run(context, TimeWorkflow)

    assert {:ok, :monotonic} = result

    {:ok, history} = WorkflowHandle.fetch_history(handle)
    assert :ok = Replayer.replay_history(TimeWorkflow, history)
  end

  test "Signals sent while the Workflow is closing are still delivered", context do
    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(client, SignalRaceWorkflow, [],
        id: "ls14-race-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue,
        execution_timeout: {180, :second}
      )

    for i <- 1..5, do: WorkflowHandle.signal(handle, "add", [i])
    WorkflowHandle.signal(handle, "stop")

    assert {:ok, received} = WorkflowHandle.result(handle, timeout: 120_000)

    assert received == [1, 2, 3, 4, 5]
  end

  test "a run's random stream differs between executions", context do
    {_h1, {:ok, first}} = run(context, RandomWorkflow)
    {_h2, {:ok, second}} = run(context, RandomWorkflow)

    refute first == second
  end
end
