defmodule Temporal.LiveServer.NexusAsyncTest do
  @moduledoc """
  LS-1 — asynchronous Nexus operations.

  The existing live Nexus test runs a *synchronous* operation, which is exactly why the
  completion-callback defect survived: `callbacks/1` read a `:callback_list` field that exists
  nowhere and is never set, so the start request carried no callback URL and every async operation
  completed without telling its caller. A synchronous operation never needs the callback, so it
  passed throughout.
  """
  use ExUnit.Case, async: false

  alias Temporal.Client.Workflow, as: WorkflowClient
  alias Temporal.Client.WorkflowHandle
  alias Temporal.Nexus.{Endpoint, OperationToken}
  alias Temporal.Testing.TestWorkflowEnvironment
  alias Temporal.Workflow

  @moduletag :integration
  @moduletag timeout: 240_000

  defmodule BackingWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls1-backing"

    def execute([value]) do
      Workflow.set_signal_handler("release", fn _args -> Workflow.put_state(:released) end)
      Workflow.condition(fn -> Workflow.get_state() == :released end)
      "provisioned:#{value}"
    end
  end

  defmodule InstantWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "ls1-instant"

    def execute([value]), do: "instant:#{value}"
  end

  defmodule ProvisionService do
    @moduledoc false
    use Temporal.Nexus.Service, service: "ls1-service"

    operation("provision",
      workflow: BackingWorkflow,
      workflow_id: &"ls1-backing-#{&1}",
      task_queue: "REPLACED_AT_RUNTIME"
    )
  end

  setup_all do
    {:ok, environment} = TestWorkflowEnvironment.create_local()
    task_queue = "ls1-#{System.unique_integer([:positive])}"
    connection = %{environment.client.connection | long_poll_timeout: 5_000}

    {:ok, worker} =
      Temporal.Worker.start_link(
        id: "ls1-worker-#{System.unique_integer([:positive])}",
        connection: connection,
        task_queue: task_queue,
        workflows: [BackingWorkflow, InstantWorkflow],
        nexus_services: [ProvisionService]
      )

    operator = Temporal.Client.operator(environment.client)
    endpoint_name = "ls1-endpoint-#{System.unique_integer([:positive])}"

    {:ok, endpoint} =
      Endpoint.create(operator, endpoint_name,
        worker: [namespace: "default", task_queue: task_queue]
      )

    on_exit(fn ->
      TestWorkflowEnvironment.teardown(environment)
    end)

    on_exit(fn ->
      Endpoint.delete(operator, endpoint.id)
      Temporal.Worker.shutdown(worker, 5_000)
    end)

    {:ok,
     environment: environment,
     connection: connection,
     task_queue: task_queue,
     endpoint: endpoint_name}
  end

  defp client(context), do: WorkflowClient.new(context.connection)

  defp start_backing(context, value) do
    {:ok, handle} =
      WorkflowClient.start(client(context), BackingWorkflow, [value],
        id: "ls1-backing-#{value}",
        task_queue: context.task_queue,
        execution_timeout: {120, :second}
      )

    handle
  end

  describe "operation token" do
    test "round-trips and names the backing Workflow", context do
      handle = start_backing(context, "token-#{System.unique_integer([:positive])}")

      token =
        "default"
        |> OperationToken.workflow_run(handle.workflow_id)
        |> OperationToken.encode()

      assert {:ok, decoded} = OperationToken.decode(token)
      assert decoded.workflow_id == handle.workflow_id
      assert decoded.namespace == "default"

      refute Map.get(decoded, :run_id)

      WorkflowHandle.signal(handle, "release")
      assert {:ok, _} = WorkflowHandle.result(handle, timeout: 60_000)
    end
  end

  describe "the backing Workflow" do
    test "is genuinely asynchronous -- it cannot complete inside a start call", context do
      handle = start_backing(context, "async-#{System.unique_integer([:positive])}")

      {:ok, description} = WorkflowHandle.describe(handle)
      assert description.status == :WORKFLOW_EXECUTION_STATUS_RUNNING

      WorkflowHandle.signal(handle, "release")
      assert {:ok, result} = WorkflowHandle.result(handle, timeout: 60_000)
      assert result =~ "provisioned:"
    end

    test "a duplicate start attaches to the existing execution rather than starting a second",
         context do
      id = "ls1-dupe-#{System.unique_integer([:positive])}"

      {:ok, first} =
        WorkflowClient.start(client(context), BackingWorkflow, [id],
          id: id,
          task_queue: context.task_queue,
          id_conflict_policy: :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
          execution_timeout: {120, :second}
        )

      {:ok, second} =
        WorkflowClient.start(client(context), BackingWorkflow, [id],
          id: id,
          task_queue: context.task_queue,
          id_conflict_policy: :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING,
          execution_timeout: {120, :second}
        )

      assert first.run_id == second.run_id

      WorkflowHandle.signal(first, "release")
      assert {:ok, _} = WorkflowHandle.result(first, timeout: 60_000)
    end
  end

  describe "the completion callback" do
    test "reaches the start request built by the operation handler", context do
      defmodule CaptureInterceptor do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:start_workflow]

        @impl true
        def intercept(:start_workflow, input, _next, owner) do
          send(owner, {:start_options, input.options})
          {:error, :captured}
        end
      end

      capturing =
        WorkflowClient.new(%{context.connection | interceptors: [{CaptureInterceptor, self()}]})

      nexus_context = %Temporal.Nexus.Context{
        namespace: "default",
        callback: "http://localhost:7243/callback",
        callback_headers: %{"nexus-token" => "abc"}
      }

      {:ok, definition} = ProvisionService.__temporal_nexus_operation__("provision")

      Temporal.Nexus.WorkflowRunOperation.start(
        %{definition | task_queue: context.task_queue},
        "cb",
        nexus_context,
        client: capturing
      )

      assert_receive {:start_options, options}

      assert [%Temporal.Api.Common.V1.Callback{variant: {:nexus, nexus}}] =
               options[:completion_callbacks],
             "no completion callback reached the start request -- an async Nexus operation " <>
               "would complete without ever notifying its caller"

      assert nexus.url == "http://localhost:7243/callback"
      assert nexus.header["nexus-token"] == "abc"

      assert nexus.header["nexus-operation-token"]
    end
  end

  describe "handler dispatch" do
    test "the service resolves its declared operations", context do
      assert ProvisionService.__temporal_nexus_operations__() == ["provision"]
      assert {:ok, definition} = ProvisionService.__temporal_nexus_operation__("provision")
      assert definition.workflow == BackingWorkflow
      assert context.endpoint =~ "ls1-endpoint-"
    end

    test "an unknown operation is refused rather than crashing the handler", _context do
      assert {:error, {:unknown_operation, "nope"}} =
               ProvisionService.execute("nope", %{}, %Temporal.Nexus.Context{client: %{}})
    end
  end
end
