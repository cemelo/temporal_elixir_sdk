defmodule Temporal.LiveServer.PluginsAndSinksTest do
  @moduledoc """
  LS-8 — plugins and sinks against a real server.

  A plugin's contribution only matters if it survives into the real connection and the real Worker;
  a sink's only interesting property is that it runs exactly once across a genuine replay, which
  needs a history long enough for a replay to happen.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule Counter do
    @moduledoc false
    def start, do: Agent.start_link(fn -> [] end, name: __MODULE__)
    def record(entry), do: Agent.update(__MODULE__, &[entry | &1])
    def all, do: Agent.get(__MODULE__, &Enum.reverse(&1))
    def reset, do: Agent.update(__MODULE__, fn _ -> [] end)
  end

  defmodule TracingInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:start_workflow]

    @impl true
    def intercept(:start_workflow, input, next, _config) do
      Counter.record(:plugin_interceptor_ran)
      next.(input)
    end
  end

  defmodule ClientPlugin do
    @moduledoc false
    @behaviour Temporal.Client.Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def interceptors(_state), do: [{TracingInterceptor, nil}]
  end

  defmodule WorkerPlugin do
    @moduledoc false
    @behaviour Temporal.Worker.Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def on_start(_state, _worker), do: Counter.record(:worker_plugin_started)

    @impl true
    def on_shutdown(_state, _worker), do: Counter.record(:worker_plugin_stopped)
  end

  defmodule Slow do
    @moduledoc false
    use Temporal.Activity, name: "ls8-slow"

    def execute([value]), do: "slow:#{value}"
  end

  defmodule SinkWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls8-sink"

    def execute([count]) do
      Workflow.sink(fn -> Counter.record(:sink_ran) end)

      Enum.each(1..count, fn i ->
        Workflow.execute_activity(Slow, [i], start_to_close_timeout: {30, :second})
      end)

      "sunk"
    end
  end

  setup_all do
    {:ok, _} = Counter.start()
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    {:ok, environment: environment}
  end

  test "a client plugin's interceptor reaches real RPCs", context do
    Counter.reset()

    {:ok, connection} =
      Temporal.Client.Connection.connect(
        target: context.environment.target,
        plugins: [{ClientPlugin, []}]
      )

    task_queue = "ls8-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls8-worker-#{System.unique_integer([:positive])}",
        connection: %{connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [SinkWorkflow],
        activities: [Slow]
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    client = WorkflowClient.new(connection)

    {:ok, handle} =
      WorkflowClient.start(client, SinkWorkflow, [1],
        id: "ls8-plugin-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    assert {:ok, "sunk"} = WorkflowHandle.result(handle, timeout: 90_000)
    assert :plugin_interceptor_ran in Counter.all()
  end

  test "a Worker plugin's lifecycle hooks fire around a real Worker", context do
    Counter.reset()
    task_queue = "ls8-#{System.unique_integer([:positive])}"

    {:ok, options} =
      Temporal.Worker.Plugin.apply(
        id: "ls8-hooks-#{System.unique_integer([:positive])}",
        connection: %{context.environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [SinkWorkflow],
        activities: [Slow],
        plugins: [{WorkerPlugin, []}]
      )

    {:ok, worker} = Temporal.Worker.start_link(options)
    :ok = Temporal.Worker.Plugin.notify(options, :on_start, worker)

    assert :worker_plugin_started in Counter.all()

    :ok = Temporal.Worker.Plugin.notify(options, :on_shutdown, worker)
    Temporal.Worker.shutdown(worker, 5_000)

    assert :worker_plugin_stopped in Counter.all()
  end

  test "sink/1 runs exactly once across a Workflow with many replays", context do
    Counter.reset()
    task_queue = "ls8-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls8-sink-#{System.unique_integer([:positive])}",
        connection: %{context.environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [SinkWorkflow],
        activities: [Slow],
        sticky_execution: false
      )

    on_exit(fn -> Temporal.Worker.shutdown(worker, 5_000) end)

    client = WorkflowClient.new(context.environment.client.connection)

    {:ok, handle} =
      WorkflowClient.start(client, SinkWorkflow, [5],
        id: "ls8-sink-run-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {180, :second}
      )

    assert {:ok, "sunk"} = WorkflowHandle.result(handle, timeout: 120_000)

    Process.sleep(200)

    sink_runs = Enum.count(Counter.all(), &(&1 == :sink_ran))

    assert sink_runs == 1,
           "sink/1 ran #{sink_runs} times across replays -- it must run exactly once"
  end
end
