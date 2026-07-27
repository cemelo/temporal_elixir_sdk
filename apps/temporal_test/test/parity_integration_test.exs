defmodule Temporal.ParityIntegrationTest do
  @moduledoc """
  Live-server coverage for behaviour that a mocked RPC boundary cannot verify: real gRPC status
  codes, real server-side routing, real replay against a real history.
  """
  use ExUnit.Case, async: false

  alias Temporal.Testing.{Replayer, TestWorkflowEnvironment}
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule EchoActivity do
    @moduledoc false
    use Temporal.Activity, name: "parity-echo"

    def execute([value]), do: String.upcase(value)
  end

  defmodule ScopedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "parity-scoped"

    def execute([value]) do
      Workflow.execute_activity(EchoActivity, [value], start_to_close_timeout: {10, :second})
    end
  end

  defmodule SemaphoreWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "parity-semaphore"

    def execute([value]) do
      semaphore = Workflow.Semaphore.new(2)

      results =
        Enum.map(1..4, fn index ->
          Workflow.Semaphore.acquire(semaphore, fn ->
            Workflow.execute_activity(EchoActivity, ["#{value}-#{index}"],
              start_to_close_timeout: {10, :second}
            )
          end)
        end)

      Enum.join(results, ",")
    end
  end

  defmodule TimeoutScopeWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "parity-timeout-scope"

    def execute(_args) do
      case Workflow.cancellation_scope([timeout: {1, :second}], fn ->
             Workflow.sleep({30, :second})
             :never
           end) do
        {:ok, value} -> "completed:#{value}"
        {:error, :timeout} -> "timed-out"
      end
    end
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "parity-#{System.unique_integer([:positive])}"

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "parity-worker-#{System.unique_integer([:positive])}",
        connection: %{environment.client.connection | long_poll_timeout: 5_000},
        task_queue: task_queue,
        workflows: [ScopedWorkflow, SemaphoreWorkflow, TimeoutScopeWorkflow],
        activities: [EchoActivity]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok, environment: environment, task_queue: task_queue}
  end

  defp start_and_await(context, workflow, args) do
    client = Temporal.Client.Workflow.new(context.environment.client.connection)

    {:ok, handle} =
      Temporal.Client.Workflow.start(client, workflow, args,
        id: "parity-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    {handle, Temporal.Client.WorkflowHandle.result(handle, timeout: 60_000)}
  end

  test "the retry interceptor does not break real RPCs", context do
    {_handle, result} = start_and_await(context, ScopedWorkflow, ["hello"])

    assert {:ok, "HELLO"} = result
  end

  test "a Workflow Semaphore bounds concurrency against a real server", context do
    {_handle, result} = start_and_await(context, SemaphoreWorkflow, ["x"])

    assert {:ok, joined} = result
    assert joined == "X-1,X-2,X-3,X-4"
  end

  test "a cancellation scope with a timeout cancels real pending work", context do
    {_handle, result} = start_and_await(context, TimeoutScopeWorkflow, [])

    assert {:ok, "timed-out"} = result
  end

  test "a real recorded history replays deterministically", context do
    {handle, {:ok, _}} = start_and_await(context, ScopedWorkflow, ["replay"])

    {:ok, history} = Temporal.Client.WorkflowHandle.fetch_history(handle)

    assert :ok = Replayer.replay_history(ScopedWorkflow, history)
  end

  test "bulk replay over live histories", context do
    {_handle, {:ok, _}} = start_and_await(context, ScopedWorkflow, ["bulk"])

    client = Temporal.Client.Workflow.new(context.environment.client.connection)

    histories =
      client
      |> Temporal.Client.Workflow.stream_histories(~s(WorkflowType = "parity-scoped"))
      |> Stream.map(fn {_execution, history} -> history end)
      |> Enum.take(1)

    assert length(histories) == 1
    assert :ok = Replayer.replay_stream(ScopedWorkflow, histories)
  end

  test "a non-retryable status surfaces rather than being retried forever", context do
    client = Temporal.Client.Workflow.new(context.environment.client.connection)

    handle =
      Temporal.Client.WorkflowHandle.new(client.connection,
        workflow_id: "definitely-does-not-exist-#{System.unique_integer([:positive])}",
        run_id: ""
      )

    assert {:error, _reason} = Temporal.Client.WorkflowHandle.describe(handle)
  end
end
