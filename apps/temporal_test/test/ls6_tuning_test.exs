defmodule Temporal.LiveServer.TuningTest do
  @moduledoc """
  LS-6 — slot suppliers and poller autoscaling against real load.

  A slot supplier's whole job is to decide whether to take work the server is offering. Unit tests
  can only assert it says yes or no; only a real Worker under real tasks shows that the decision is
  actually consulted and that work still completes under it.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Worker.SlotSupplier
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule Work do
    @moduledoc false
    use Temporal.Activity, name: "ls6-work"

    def execute([value]), do: "done:#{value}"
  end

  defmodule FanOutWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls6-fanout"

    def execute([count]) do
      1..count
      |> Enum.map(&Workflow.start_activity(Work, [&1], start_to_close_timeout: {30, :second}))
      |> Enum.map_join(",", &Workflow.await/1)
    end
  end

  defmodule ObservedPolicy do
    @moduledoc false
    @behaviour Temporal.Worker.SlotSupplier.Policy

    @impl true
    def init(options) do
      {:ok,
       %{owner: Keyword.fetch!(options, :owner), used: 0, limit: Keyword.get(options, :max, 4)}}
    end

    @impl true
    def try_reserve(%{used: used, limit: limit} = state, slot_info) when used < limit do
      send(state.owner, {:reserved, slot_info.type})
      {:ok, %{state | used: used + 1}}
    end

    def try_reserve(state, _slot_info), do: {:full, state}

    @impl true
    def release(state, outcome) do
      send(state.owner, {:released, outcome})
      %{state | used: max(state.used - 1, 0)}
    end

    @impl true
    def status(state), do: %{limit: state.limit, used: state.used}
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    connection = %{environment.client.connection | long_poll_timeout: 5_000}
    {:ok, environment: environment, connection: connection}
  end

  defp run_fanout(context, worker_options, count) do
    task_queue = "ls6-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        Keyword.merge(
          [
            id: "ls6-worker-#{System.unique_integer([:positive])}",
            connection: context.connection,
            task_queue: task_queue,
            workflows: [FanOutWorkflow],
            activities: [Work]
          ],
          worker_options
        )
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, FanOutWorkflow, [count],
        id: "ls6-run-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {180, :second}
      )

    WorkflowHandle.result(handle, timeout: 120_000)
  end

  test "a resource-based supplier still completes real work", context do
    result =
      run_fanout(
        context,
        [
          tuner: [
            activity:
              {SlotSupplier.ResourceBased,
               sampler: fn -> %{cpu: 0.1, memory: 0.1} end,
               min_slots: 1,
               max_slots: 8,
               ramp_throttle_ms: 0}
          ]
        ],
        6
      )

    assert {:ok, joined} = result
    assert joined == "done:1,done:2,done:3,done:4,done:5,done:6"
  end

  test "a saturated resource-based supplier still finishes, just more slowly", context do
    result =
      run_fanout(
        context,
        [
          tuner: [
            activity:
              {SlotSupplier.ResourceBased,
               sampler: fn -> %{cpu: 0.99, memory: 0.99} end,
               min_slots: 1,
               max_slots: 8,
               ramp_throttle_ms: 0}
          ]
        ],
        4
      )

    assert {:ok, "done:1,done:2,done:3,done:4"} = result
  end

  test "a custom policy is consulted for real tasks and told the outcome", context do
    owner = self()

    result =
      run_fanout(
        context,
        [tuner: [activity: {ObservedPolicy, owner: owner, max: 4}]],
        3
      )

    assert {:ok, "done:1,done:2,done:3"} = result

    assert_received {:reserved, :activity}
    assert_received {:released, outcome}
    assert outcome in [:completed, :failed, :timed_out]
  end

  test "a fixed limit below the fan-out still completes every Activity", context do
    assert {:ok, joined} = run_fanout(context, [max_concurrent_activities: 2], 5)
    assert joined == "done:1,done:2,done:3,done:4,done:5"
  end

  test "poller autoscaling can be enabled without breaking execution", context do
    result =
      run_fanout(
        context,
        [poller_autoscaling: true, min_pollers: 1, max_pollers: 4],
        3
      )

    assert {:ok, "done:1,done:2,done:3"} = result
  end
end
