defmodule Temporal.Nexus.WorkflowUpdateOperationTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{Link, WorkflowExecution}
  alias Temporal.Api.Update.V1.{Outcome, UpdateRef}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Failure.NexusHandlerError
  alias Temporal.Nexus.{Context, OperationToken}

  defmodule Service do
    @moduledoc false
    use Temporal.Nexus.Service, service: "orders"

    operation("approve", update: "approve", workflow_id: &"order-#{&1.order_id}")

    operation("pinned",
      update: "approve",
      workflow_id: "order-1",
      run_id: "run-pinned",
      update_id: &"approve-#{&1.order_id}",
      args: &[&1.order_id, :extra],
      cancel: fn token, _context -> {:error, {:cancelled_by_user_function, token.update_id}} end
    )
  end

  defmodule Server do
    @moduledoc false
    def intercept(:client_rpc, input, _next, {owner, agent}) do
      send(owner, {:rpc, input.rpc, input.request})
      Agent.get_and_update(agent, fn [next | rest] -> {next, rest} end)
    end
  end

  defp client(responses) do
    {:ok, agent} = Agent.start_link(fn -> responses end)

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "callee",
      identity: "handler",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Server, {self(), agent}}]
    }

    %Temporal.Client{connection: connection}
  end

  defp context(client, overrides \\ %{}) do
    Map.merge(
      %Context{
        namespace: "callee",
        request_id: "nexus-request-1",
        callback: "https://callback.example/complete",
        callback_headers: %{"caller-header" => "kept"},
        links: [],
        client: client
      },
      overrides
    )
  end

  defp response(fields) do
    {:ok,
     struct(
       WS.UpdateWorkflowExecutionResponse,
       Keyword.merge(
         [
           update_ref: %UpdateRef{
             workflow_execution: %WorkflowExecution{
               workflow_id: "order-7",
               run_id: "run-resolved"
             },
             update_id: "nexus-request-1"
           },
           stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
         ],
         fields
       )
     )}
  end

  defp token(encoded) do
    {:ok, token} = OperationToken.decode(encoded)
    token
  end

  test "sends the Update with the Nexus request id, a callback and the token, and goes async" do
    client = client([response([])])

    assert {:async, encoded} = Service.execute("approve", %{order_id: 7}, context(client))

    assert_receive {:rpc, :update_workflow_execution, request}
    assert request.namespace == "callee"
    assert request.workflow_execution.workflow_id == "order-7"
    assert request.workflow_execution.run_id == ""

    assert request.wait_policy.lifecycle_stage ==
             :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED

    assert request.request.input.name == "approve"
    # The Update id defaults to the Nexus request id, so a retried start is the same Update.
    assert request.request.meta.update_id == "nexus-request-1"
    assert request.request.request_id == "nexus-request-1"
    assert Connection.decode(client.connection, request.request.input.args) == [%{order_id: 7}]

    assert [callback] = request.request.completion_callbacks

    assert {:nexus, %{url: "https://callback.example/complete", header: headers}} =
             callback.variant

    assert headers["caller-header"] == "kept"

    # The callback's token cannot name the run yet; the one returned to the caller does.
    assert %OperationToken{type: :workflow_update, run_id: nil, update_id: "nexus-request-1"} =
             token(headers["nexus-operation-token"])

    assert %OperationToken{
             type: :workflow_update,
             namespace: "callee",
             workflow_id: "order-7",
             run_id: "run-resolved",
             update_id: "nexus-request-1"
           } = token(encoded)
  end

  test "definition options choose the run, the Update id and the arguments" do
    client = client([response([])])

    assert {:async, _token} = Service.execute("pinned", %{order_id: 9}, context(client))

    assert_receive {:rpc, :update_workflow_execution, request}

    assert request.workflow_execution == %WorkflowExecution{
             workflow_id: "order-1",
             run_id: "run-pinned"
           }

    assert request.request.meta.update_id == "approve-9"
    assert Connection.decode(client.connection, request.request.input.args) == [9, :extra]

    [callback] = request.request.completion_callbacks
    {:nexus, %{header: headers}} = callback.variant
    assert token(headers["nexus-operation-token"]).run_id == "run-pinned"
  end

  test "an Update that already completed is answered synchronously" do
    connection = client([]).connection

    outcome = %Outcome{value: {:success, Connection.encode(connection, [:approved])}}
    client = client([response(outcome: outcome)])

    assert {:ok, :approved} = Service.execute("approve", %{order_id: 7}, context(client))
  end

  test "an Update that already failed is a failed operation" do
    failure = %Temporal.Api.Failure.V1.Failure{message: "not allowed"}
    client = client([response(outcome: %Outcome{value: {:failure, failure}})])

    assert {:error, error} = Service.execute("approve", %{order_id: 7}, context(client))
    assert Exception.message(error) =~ "failed"
  end

  test "a response short of acceptance is asked again with the same Update" do
    client =
      client([
        response(stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ADMITTED),
        response([])
      ])

    assert {:async, _token} = Service.execute("approve", %{order_id: 7}, context(client))

    assert_receive {:rpc, :update_workflow_execution, first}
    assert_receive {:rpc, :update_workflow_execution, second}
    assert first.request.meta.update_id == second.request.meta.update_id
  end

  test "the Update's link is returned to the caller" do
    link = %Link{
      variant:
        {:workflow_event,
         %Link.WorkflowEvent{namespace: "callee", workflow_id: "order-7", run_id: "run-resolved"}}
    }

    client = client([response(link: link)])

    {result, links} =
      Context.collect_outbound_links(fn ->
        Service.execute("approve", %{order_id: 7}, context(client))
      end)

    assert {:async, _token} = result
    assert length(links) == 1
  end

  test "a request with no callback URL is a bad request, and nothing is sent" do
    client = client([])

    assert {:error, %NexusHandlerError{type: "BAD_REQUEST", message: message}} =
             Service.execute("approve", %{order_id: 7}, context(client, %{callback: nil}))

    assert message =~ "callback URL is required"
    refute_received {:rpc, _rpc, _request}
  end

  describe "cancel" do
    test "an Update-backed operation cannot be cancelled by default" do
      encoded =
        OperationToken.encode(OperationToken.workflow_update("callee", "order-7", "run-1", "u-1"))

      assert {:error, %NexusHandlerError{type: "NOT_IMPLEMENTED", message: message}} =
               Service.cancel("approve", encoded, context(client([])))

      assert message == "cannot cancel an UpdateWorkflow operation"
    end

    test "a definition's cancel function is given the decoded token" do
      encoded =
        OperationToken.encode(OperationToken.workflow_update("callee", "order-1", nil, "u-9"))

      assert {:error, {:cancelled_by_user_function, "u-9"}} =
               Service.cancel("pinned", encoded, context(client([])))
    end

    test "an Activity-backed token cancels the Activity it names" do
      client = client([{:ok, %WS.RequestCancelActivityExecutionResponse{}}])
      encoded = OperationToken.encode(OperationToken.activity("callee", "activity-1", "run-1"))

      assert :ok = Service.cancel("approve", encoded, context(client))

      assert_receive {:rpc, :request_cancel_activity_execution, request}
      assert request.activity_id == "activity-1"
      assert request.run_id == "run-1"
      assert request.reason == "Nexus Operation cancellation requested"
    end

    test "a token that cannot be read is a bad request" do
      assert {:error, %NexusHandlerError{type: "BAD_REQUEST"}} =
               Service.cancel("approve", "not-a-token", context(client([])))
    end
  end
end
