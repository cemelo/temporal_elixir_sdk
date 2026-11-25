defmodule Temporal.LiveServer.WorkerProtocolTest do
  @moduledoc """
  LS-18 — what a Worker learns from, and tells, a real server.

  The Namespace probe, payload size limits enforced before a completion is sent, Worker
  heartbeats where the server takes them, and `ShutdownWorker` on the way out.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Worker.NamespaceInfo

  @moduletag :integration
  @moduletag timeout: 180_000

  defmodule OversizedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls18-oversized"

    # Random bytes, because the default converter compresses and zeros would shrink to nothing.
    # Not replay-safe, which does not matter here: the task is failed before it is recorded.
    def execute([size]), do: :crypto.strong_rand_bytes(size)
  end

  defmodule Spy do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, next, owner) do
      result = next.(input)

      if input.rpc in [:record_worker_heartbeat, :shutdown_worker, :describe_namespace],
        do: send(owner, {:rpc, input.rpc, input.request, result})

      result
    end
  end

  setup do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls18-#{System.unique_integer([:positive])}"
    id = "ls18-worker-#{System.unique_integer([:positive])}"

    connection = %{
      environment.client.connection
      | long_poll_timeout: 5_000,
        interceptors: [{Spy, self()}]
    }

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: id,
        connection: connection,
        task_queue: task_queue,
        workflows: [OversizedWorkflow],
        worker_heartbeat_interval: 1_000
      )

    on_exit(fn -> TestWorkflowEnvironment.teardown(environment) end)

    {:ok,
     environment: environment,
     worker: worker,
     id: id,
     task_queue: task_queue,
     connection: connection}
  end

  defp wait_for_info(id, attempts \\ 200) do
    case NamespaceInfo.get(id) do
      nil when attempts > 0 ->
        Process.sleep(25)
        wait_for_info(id, attempts - 1)

      info ->
        info
    end
  end

  test "the Worker learns the Namespace's limits and capabilities", context do
    assert_receive {:rpc, :describe_namespace, _request, {:ok, _response}}, 5_000
    info = wait_for_info(context.id)

    assert %NamespaceInfo{} = info
    assert is_integer(info.blob_size_limit) and info.blob_size_limit > 0

    IO.puts(
      "\nLS-18: blob limit #{info.blob_size_limit}; capabilities " <>
        inspect(for {key, true} <- info.capabilities, do: key)
    )

    if NamespaceInfo.capability?(info, :worker_heartbeats) do
      assert_receive {:rpc, :record_worker_heartbeat, request, {:ok, _response}}, 5_000

      assert [%{worker_instance_key: id, status: :WORKER_STATUS_RUNNING}] =
               request.worker_heartbeat

      assert id == context.id
    end

    # What the server itself now says about this Worker, not just that it accepted the call.
    described = describe_worker(context)

    if NamespaceInfo.capability?(info, :worker_heartbeats) do
      assert {:ok, %{worker_info: %{worker_heartbeat: recorded}}} = described
      assert recorded.worker_instance_key == context.id
      assert recorded.task_queue == context.task_queue
      assert recorded.sdk_name == "temporal-elixir"
      assert recorded.status == :WORKER_STATUS_RUNNING
      assert recorded.host_info.worker_grouping_key == Temporal.Worker.Heartbeat.grouping_key()
    end

    assert :ok = Temporal.Worker.shutdown(context.worker, 5_000)
    assert_receive {:rpc, :shutdown_worker, request, result}, 5_000
    assert request.worker_instance_key == context.id
    assert match?({:ok, _}, result), "ShutdownWorker was refused: #{inspect(result)}"

    if NamespaceInfo.capability?(info, :worker_heartbeats) do
      # The final heartbeat rode on ShutdownWorker, so the server no longer lists it as running.
      case describe_worker(context) do
        {:ok, %{worker_info: %{worker_heartbeat: %{status: status}}}} ->
          IO.puts("LS-18: after shutdown the server reports the Worker as #{status}.")
          assert status in [:WORKER_STATUS_SHUTTING_DOWN, :WORKER_STATUS_SHUTDOWN]

        {:error, reason} ->
          IO.puts("LS-18: after shutdown the server no longer knows the Worker.")
          assert Temporal.Client.Error.grpc_status(reason) == 5
      end
    end
  end

  defp describe_worker(context) do
    Temporal.Client.Service.rpc(
      context.environment.client.connection,
      :workflow,
      :describe_worker,
      %Temporal.Api.Workflowservice.V1.DescribeWorkerRequest{
        namespace: "default",
        worker_instance_key: context.id
      },
      []
    )
  end

  test "a result over the Namespace blob limit fails the Workflow Task with a named cause",
       context do
    info = wait_for_info(context.id)
    client = WorkflowClient.new(context.connection)

    {:ok, handle} =
      WorkflowClient.start(client, OversizedWorkflow, [info.blob_size_limit + 1_024],
        id: "ls18-#{System.unique_integer([:positive])}",
        task_queue: context.task_queue
      )

    cause =
      Enum.find_value(1..200, fn _attempt ->
        {:ok, history} = WorkflowHandle.fetch_history(handle)
        events = if is_list(history), do: history, else: history.events

        Enum.find_value(events, fn
          %{attributes: {:workflow_task_failed_event_attributes, attrs}} -> attrs
          _ -> nil
        end) || (Process.sleep(50) && nil)
      end)

    assert cause, "the Workflow Task never failed"
    assert cause.cause == :WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE
    assert cause.failure.message =~ "[TMPRL1103]"

    WorkflowHandle.terminate(handle, "ls18 done")
    Temporal.Worker.shutdown(context.worker, 5_000)
  end
end
