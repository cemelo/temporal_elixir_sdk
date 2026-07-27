defmodule Temporal.Client.WorkflowHandleTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.History.V1
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Query.V1.QueryRejected
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end
  end

  test "constructs Workflow lifecycle mutation requests" do
    {handle, _connection} = handle(fn _ -> {:ok, %{}} end)

    assert {:ok, _} = WorkflowHandle.describe(handle)
    assert_receive {:rpc, :describe_workflow_execution, describe}
    assert describe.execution.workflow_id == "workflow-id"
    assert describe.execution.run_id == "run-id"

    assert {:ok, _} = WorkflowHandle.signal(handle, "signal", [42], request_id: "signal-id")
    assert_receive {:rpc, :signal_workflow_execution, signal}
    assert signal.signal_name == "signal"
    assert signal.request_id == "signal-id"

    assert {:ok, _} = WorkflowHandle.cancel(handle, reason: "cancel", request_id: "cancel-id")
    assert_receive {:rpc, :request_cancel_workflow_execution, cancel}
    assert cancel.reason == "cancel"
    assert cancel.first_execution_run_id == "first-run-id"

    assert {:ok, _} = WorkflowHandle.terminate(handle, "terminate", [:details])
    assert_receive {:rpc, :terminate_workflow_execution, terminate}
    assert terminate.reason == "terminate"

    assert {:ok, _} =
             WorkflowHandle.reset(handle, 12, "reset",
               exclude_types: [:RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL]
             )

    assert_receive {:rpc, :reset_workflow_execution, reset}
    assert reset.workflow_task_finish_event_id == 12
    assert reset.reset_reapply_exclude_types == [:RESET_REAPPLY_EXCLUDE_TYPE_SIGNAL]

    assert {:ok, _} = WorkflowHandle.delete(handle)
    assert_receive {:rpc, :delete_workflow_execution, delete}
    assert delete.workflow_execution.workflow_id == "workflow-id"
  end

  test "fetches and preserves every Event History page in order" do
    page = start_supervised!({Agent, fn -> 0 end})

    responder = fn %{rpc: :get_workflow_execution_history} ->
      case Agent.get_and_update(page, fn current -> {current, current + 1} end) do
        0 ->
          {:ok,
           %WS.GetWorkflowExecutionHistoryResponse{
             history: %History{events: [event(1), event(2)]},
             next_page_token: "next"
           }}

        1 ->
          {:ok,
           %WS.GetWorkflowExecutionHistoryResponse{
             history: %History{events: [event(3)]},
             next_page_token: <<>>
           }}
      end
    end

    {handle, _connection} = handle(responder)
    assert {:ok, events} = WorkflowHandle.fetch_history(handle, page_size: 2)
    assert Enum.map(events, & &1.event_id) == [1, 2, 3]

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: <<>>}}

    assert_receive {:rpc, :get_workflow_execution_history,
                    %WS.GetWorkflowExecutionHistoryRequest{next_page_token: "next"}}
  end

  test "decodes empty and multi-valued Query answers with headers" do
    responder = fn %{rpc: :query_workflow, request: request} ->
      values = if request.query.query_type == "empty", do: [], else: [1, 2]
      {:ok, %WS.QueryWorkflowResponse{query_result: encode(values)}}
    end

    {handle, connection} = handle(responder)
    assert {:ok, nil} = WorkflowHandle.query(handle, "empty")
    assert_receive {:rpc, :query_workflow, empty_request}
    assert empty_request.query.query_type == "empty"

    assert {:ok, [1, 2]} =
             WorkflowHandle.query(handle, "multiple", [], headers: %{trace: "header"})

    assert_receive {:rpc, :query_workflow, multiple_request}

    assert Connection.decode_one(connection, multiple_request.query.header.fields["trace"]) ==
             "header"
  end

  test "returns an empty list when Event History responses omit the History field" do
    responder = fn %{rpc: :get_workflow_execution_history} ->
      {:ok, %WS.GetWorkflowExecutionHistoryResponse{history: nil, next_page_token: <<>>}}
    end

    {handle, _connection} = handle(responder)
    assert {:ok, []} = WorkflowHandle.fetch_history(handle)
  end

  test "decodes Query answers and reports rejected Queries" do
    responder = fn %{rpc: :query_workflow, request: request} ->
      if request.query.query_type == "rejected" do
        {:ok,
         %WS.QueryWorkflowResponse{
           query_rejected: %QueryRejected{
             status: :WORKFLOW_EXECUTION_STATUS_COMPLETED
           }
         }}
      else
        {:ok,
         %WS.QueryWorkflowResponse{
           query_result: encode([%{answer: 42}])
         }}
      end
    end

    {handle, _connection} = handle(responder)
    assert {:ok, %{answer: 42}} = WorkflowHandle.query(handle, "answer")

    assert {:error,
            %Temporal.Client.Error.QueryRejectedError{
              status: :WORKFLOW_EXECUTION_STATUS_COMPLETED
            }} = WorkflowHandle.query(handle, "rejected")
  end

  test "decodes successful Workflow close results" do
    responder = fn %{rpc: :get_workflow_execution_history} ->
      close =
        event(
          5,
          :workflow_execution_completed_event_attributes,
          %V1.WorkflowExecutionCompletedEventAttributes{result: encode(["done"])}
        )

      {:ok, %WS.GetWorkflowExecutionHistoryResponse{history: %History{events: [close]}}}
    end

    {handle, _connection} = handle(responder)
    assert {:ok, "done"} = WorkflowHandle.result(handle, timeout: 1_000)
  end

  defp handle(responder) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }

    handle =
      WorkflowHandle.new(connection,
        workflow_id: "workflow-id",
        run_id: "run-id",
        first_execution_run_id: "first-run-id",
        result_run_id: "run-id"
      )

    {handle, connection}
  end

  defp event(id), do: %V1.HistoryEvent{event_id: id}

  defp event(id, field, attrs) do
    %V1.HistoryEvent{event_id: id, attributes: {field, attrs}}
  end

  defp encode(values) do
    Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, values)
  end
end
