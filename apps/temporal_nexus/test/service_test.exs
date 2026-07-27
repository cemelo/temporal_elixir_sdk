defmodule Temporal.Nexus.ServiceTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Nexus.{Context, Link, OperationToken, WorkflowRunOperation}

  defmodule ProvisionWorkflow do
    @moduledoc false
    def __temporal_workflow_type__, do: "provision"
  end

  defmodule MyService do
    @moduledoc false
    use Temporal.Nexus.Service, service: "my-service"

    operation("provision",
      workflow: ProvisionWorkflow,
      workflow_id: &"provision-#{&1.tenant_id}",
      task_queue: "provisioning"
    )

    operation("static",
      workflow: ProvisionWorkflow,
      workflow_id: "fixed-id",
      task_queue: "q"
    )
  end

  defmodule StartInterceptor do
    @moduledoc false

    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})

      case Process.get(:start_result, {:ok, %WS.StartWorkflowExecutionResponse{run_id: "run-1"}}) do
        {:ok, response} -> {:ok, response}
        error -> error
      end
    end
  end

  defp nexus_client do
    connection = %Temporal.Client.Connection{
      channel: nil,
      target: "test",
      namespace: "callee-namespace",
      identity: "test",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{StartInterceptor, self()}]
    }

    %Temporal.Client{connection: connection}
  end

  test "declared operations are exposed" do
    assert MyService.__temporal_nexus_operations__() == ["provision", "static"]

    assert {:ok, definition} = MyService.__temporal_nexus_operation__("provision")
    assert definition.task_queue == "provisioning"
    assert definition.workflow == ProvisionWorkflow
  end

  test "an undeclared operation resolves to :error" do
    assert MyService.__temporal_nexus_operation__("nope") == :error
  end

  test "the service name is exposed" do
    assert MyService.__temporal_nexus_service__() == "my-service"
  end

  test "an unknown operation is an error, not a crash" do
    assert {:error, {:unknown_operation, "nope"}} = MyService.execute("nope", %{}, %{client: %{}})
  end

  test "a context without a client is refused rather than failing obscurely later" do
    assert {:error, :no_client_in_nexus_context} =
             MyService.execute("provision", %{tenant_id: 1}, %{})
  end

  describe "workflow_id resolution" do
    test "a function of the input makes retries idempotent" do
      {:ok, definition} = MyService.__temporal_nexus_operation__("provision")

      assert WorkflowRunOperation.resolve_workflow_id(definition, %{tenant_id: 42}) ==
               "provision-42"
    end

    test "the same input always resolves to the same id" do
      {:ok, definition} = MyService.__temporal_nexus_operation__("provision")
      input = %{tenant_id: 7}

      assert WorkflowRunOperation.resolve_workflow_id(definition, input) ==
               WorkflowRunOperation.resolve_workflow_id(definition, input)
    end

    test "a static string is accepted" do
      {:ok, definition} = MyService.__temporal_nexus_operation__("static")

      assert WorkflowRunOperation.resolve_workflow_id(definition, %{}) == "fixed-id"
    end

    test "a missing workflow_id is a clear error" do
      assert_raise ArgumentError, ~r/requires :workflow_id/, fn ->
        WorkflowRunOperation.resolve_workflow_id(%{}, %{})
      end
    end
  end

  describe "response links" do
    test "a started Workflow contributes a link back to itself" do
      client = nexus_client()
      {:ok, definition} = MyService.__temporal_nexus_operation__("provision")
      context = %Context{namespace: "callee-namespace", client: client}

      {result, links} =
        Context.collect_outbound_links(fn ->
          WorkflowRunOperation.start(definition, %{tenant_id: 42}, context, client: client)
        end)

      assert {:async, _token} = result
      assert_received {:rpc, :start_workflow_execution, _request}

      assert [%Temporal.Api.Nexus.V1.Link{url: url, type: type}] = links
      assert type == Link.workflow_event_type()

      assert Link.from_link(url) == %{
               namespace: "callee-namespace",
               workflow_id: "provision-42",
               run_id: "run-1",
               event_id: 1,
               event_type: "WorkflowExecutionStarted"
             }
    end

    test "a start that failed contributes nothing" do
      client = nexus_client()
      Process.put(:start_result, {:error, :unavailable})
      {:ok, definition} = MyService.__temporal_nexus_operation__("provision")
      context = %Context{namespace: "callee-namespace", client: client}

      assert {{:error, :unavailable}, []} =
               Context.collect_outbound_links(fn ->
                 WorkflowRunOperation.start(definition, %{tenant_id: 42}, context, client: client)
               end)
    end

    test "links a handler contributed do not leak into the next operation" do
      client = nexus_client()
      {:ok, definition} = MyService.__temporal_nexus_operation__("provision")
      context = %Context{namespace: "callee-namespace", client: client}

      {_result, first} =
        Context.collect_outbound_links(fn ->
          WorkflowRunOperation.start(definition, %{tenant_id: 1}, context, client: client)
        end)

      {_result, second} =
        Context.collect_outbound_links(fn -> :ok end)

      assert length(first) == 1
      assert second == []
      assert Context.outbound_links() == []
    end

    test "a Temporal link with no Nexus representation is dropped rather than raised" do
      assert {:ok, []} =
               Context.collect_outbound_links(fn ->
                 Context.put_outbound_link(%Temporal.Api.Common.V1.Link{variant: nil})
               end)
    end
  end

  describe "cancel" do
    test "an undecodable token is refused rather than cancelling the wrong Workflow" do
      assert {:error, :invalid_token} =
               WorkflowRunOperation.cancel("garbage", client: %{connection: nil})
    end

    test "an unsupported version is refused" do
      encoded =
        %{"v" => 99, "t" => 1, "ns" => "ns", "wid" => "wf"}
        |> Jason.encode!()
        |> Base.url_encode64(padding: false)

      assert {:error, {:unsupported_token_version, 99}} =
               WorkflowRunOperation.cancel(encoded, client: %{connection: nil})
    end

    test "a valid token names the Workflow to cancel" do
      assert {:ok, %OperationToken{workflow_id: "wf-1"}} =
               "ns"
               |> OperationToken.workflow_run("wf-1")
               |> OperationToken.encode()
               |> OperationToken.decode()
    end
  end
end
