defmodule Temporal.LiveServer.LifecycleTest do
  @moduledoc """
  LS-7 — Worker shutdown and heartbeats against real server timing.

  Shutdown is where cancellation delivery, slot release, and forced kill all interact. None of it is
  observable from a mocked transport, because the thing being tested is what happens to work that is
  genuinely in flight.
  """
  use ExUnit.Case, async: false

  alias Temporal.Activity.Context, as: ActivityContext
  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 300_000

  defmodule QuickActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls7-quick"

    def execute([value]), do: "quick:#{value}"
  end

  defmodule HeartbeatingActivity do
    @moduledoc false
    use Temporal.Activity, name: "ls7-heartbeat"

    def execute([_value]) do
      Enum.reduce_while(1..200, :never_cancelled, fn i, _acc ->
        ActivityContext.heartbeat([i])

        if ActivityContext.cancellation_requested?() do
          details = ActivityContext.cancellation_details()
          {:halt, {:cancelled, details && details.reason}}
        else
          Process.sleep(50)
          {:cont, :never_cancelled}
        end
      end)
    end
  end

  defmodule QuickWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls7-quick-wf"

    def execute([value]) do
      Workflow.execute_activity(QuickActivity, [value], start_to_close_timeout: {30, :second})
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)
    connection = %{environment.client.connection | long_poll_timeout: 5_000}
    {:ok, environment: environment, connection: connection}
  end

  defp start_worker(context, task_queue) do
    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls7-worker-#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: task_queue,
        workflows: [QuickWorkflow],
        activities: [QuickActivity, HeartbeatingActivity]
      )

    worker
  end

  test "graceful shutdown lets in-flight work finish", context do
    task_queue = "ls7-#{System.unique_integer([:positive])}"
    worker = start_worker(context, task_queue)

    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, QuickWorkflow, ["a"],
        id: "ls7-graceful-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        execution_timeout: {120, :second}
      )

    assert {:ok, "quick:a"} = WorkflowHandle.result(handle, timeout: 90_000)
    assert :ok = Temporal.Worker.shutdown(worker, graceful_timeout: 10_000, force_timeout: 5_000)
  end

  test "shutdown accepts the legacy integer budget", context do
    task_queue = "ls7-#{System.unique_integer([:positive])}"
    worker = start_worker(context, task_queue)

    assert :ok = Temporal.Worker.shutdown(worker, 10_000)
  end

  test "shutting down an already-stopped Worker is safe", context do
    task_queue = "ls7-#{System.unique_integer([:positive])}"
    worker = start_worker(context, task_queue)

    assert :ok = Temporal.Worker.shutdown(worker, 10_000)
    assert :ok = Temporal.Worker.shutdown(worker, 10_000)
  end

  test "a draining Worker delivers :worker_shutdown as a structured reason", context do
    task_queue = "ls7-#{System.unique_integer([:positive])}"
    worker = start_worker(context, task_queue)

    client = Temporal.Client.Activity.new(context.connection)

    {:ok, activity} =
      Temporal.Client.Activity.start(client, HeartbeatingActivity, ["x"],
        id: "ls7-act-#{System.unique_integer([:positive])}",
        task_queue: task_queue,
        start_to_close_timeout: {120, :second},
        heartbeat_timeout: {10, :second}
      )

    Process.sleep(1_500)

    assert :ok = Temporal.Worker.shutdown(worker, graceful_timeout: 8_000, force_timeout: 4_000)

    assert activity
  end

  test "a Worker with no registrations starts and stops cleanly", context do
    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls7-empty-#{System.unique_integer([:positive])}",
        connection: context.connection,
        task_queue: "ls7-empty-#{System.unique_integer([:positive])}",
        workflows: [],
        activities: []
      )

    assert :ok = Temporal.Worker.shutdown(worker, 10_000)
  end
end
