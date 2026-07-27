defmodule Temporal.Client.WorkflowHandleApi002Test do
  use ExUnit.Case, async: true

  alias Google.Protobuf.FieldMask
  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.History.V1.{History, HistoryEvent}
  alias Temporal.Api.Workflow.V1.WorkflowExecutionOptions
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      responder.(input)
    end
  end

  test "pauses a Workflow Execution with generated request fields" do
    handle =
      handle(fn %{rpc: :pause_workflow_execution} ->
        {:ok, %WS.PauseWorkflowExecutionResponse{}}
      end)

    assert {:ok, %WS.PauseWorkflowExecutionResponse{}} =
             WorkflowHandle.pause(handle,
               namespace: "other-namespace",
               reason: "maintenance",
               request_id: "pause-request-id"
             )

    assert_receive {:rpc, :pause_workflow_execution,
                    %WS.PauseWorkflowExecutionRequest{} = request, options}

    assert request.namespace == "other-namespace"
    assert request.workflow_id == "workflow-id"
    assert request.run_id == "run-id"
    assert request.identity == "client-id"
    assert request.reason == "maintenance"
    assert request.request_id == "pause-request-id"
    assert options[:namespace] == "other-namespace"
  end

  test "unpauses a Workflow Execution with only its generated reason fields" do
    handle =
      handle(fn %{rpc: :unpause_workflow_execution} ->
        {:ok, %WS.UnpauseWorkflowExecutionResponse{}}
      end)

    assert {:ok, %WS.UnpauseWorkflowExecutionResponse{}} =
             WorkflowHandle.unpause(handle,
               namespace: "other-namespace",
               reason: "maintenance complete",
               request_id: "unpause-request-id"
             )

    assert_receive {:rpc, :unpause_workflow_execution,
                    %WS.UnpauseWorkflowExecutionRequest{} = request, _options}

    assert request.namespace == "other-namespace"
    assert request.workflow_id == "workflow-id"
    assert request.run_id == "run-id"
    assert request.identity == "client-id"
    assert request.reason == "maintenance complete"
    assert request.request_id == "unpause-request-id"
    refute Map.has_key?(request, :reset_attempts)
    refute Map.has_key?(request, :reset_heartbeat)
  end

  test "updates Workflow Execution options with generated values" do
    workflow_execution_options = %WorkflowExecutionOptions{}
    update_mask = %FieldMask{paths: ["priority"]}

    handle =
      handle(fn %{rpc: :update_workflow_execution_options} ->
        {:ok,
         %WS.UpdateWorkflowExecutionOptionsResponse{
           workflow_execution_options: workflow_execution_options
         }}
      end)

    assert {:ok,
            %WS.UpdateWorkflowExecutionOptionsResponse{
              workflow_execution_options: ^workflow_execution_options
            }} =
             WorkflowHandle.update_options(
               handle,
               workflow_execution_options,
               update_mask,
               namespace: "other-namespace"
             )

    assert_receive {:rpc, :update_workflow_execution_options,
                    %WS.UpdateWorkflowExecutionOptionsRequest{} = request, _options}

    assert request.namespace == "other-namespace"

    assert request.workflow_execution == %WorkflowExecution{
             workflow_id: "workflow-id",
             run_id: "run-id"
           }

    assert request.workflow_execution_options == workflow_execution_options
    assert request.update_mask == update_mask
    assert request.identity == "client-id"
  end

  test "fetches every reverse History page without disturbing server order" do
    responder = fn
      %{
        rpc: :get_workflow_execution_history_reverse,
        request: %WS.GetWorkflowExecutionHistoryReverseRequest{next_page_token: <<>>}
      } ->
        {:ok,
         %WS.GetWorkflowExecutionHistoryReverseResponse{
           history: %History{events: [event(6), event(5)]},
           next_page_token: "older"
         }}

      %{
        rpc: :get_workflow_execution_history_reverse,
        request: %WS.GetWorkflowExecutionHistoryReverseRequest{next_page_token: "older"}
      } ->
        {:ok,
         %WS.GetWorkflowExecutionHistoryReverseResponse{
           history: %History{events: [event(4), event(3)]},
           next_page_token: <<>>
         }}
    end

    handle = handle(responder)

    assert {:ok, events} =
             WorkflowHandle.fetch_history_reverse(handle,
               namespace: "history-namespace",
               page_size: 2
             )

    assert Enum.map(events, & &1.event_id) == [6, 5, 4, 3]

    assert_receive {:rpc, :get_workflow_execution_history_reverse,
                    %WS.GetWorkflowExecutionHistoryReverseRequest{} = first, _options}

    assert first.namespace == "history-namespace"
    assert first.execution == %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"}
    assert first.maximum_page_size == 2
    assert first.next_page_token == <<>>

    assert_receive {:rpc, :get_workflow_execution_history_reverse,
                    %WS.GetWorkflowExecutionHistoryReverseRequest{} = second, _options}

    assert second.execution == first.execution
    assert second.maximum_page_size == 2
    assert second.next_page_token == "older"
  end

  test "validates generated update values and unsupported reset flags before an RPC" do
    handle = handle(fn input -> flunk("unexpected RPC: #{inspect(input.rpc)}") end)
    workflow_execution_options = %WorkflowExecutionOptions{}
    update_mask = %FieldMask{paths: ["priority"]}

    assert_raise ArgumentError,
                 "workflow_execution_options must be a %Temporal.Api.Workflow.V1.WorkflowExecutionOptions{}",
                 fn -> WorkflowHandle.update_options(handle, %{}, update_mask) end

    assert_raise ArgumentError,
                 "update_mask must be a %Google.Protobuf.FieldMask{}",
                 fn ->
                   WorkflowHandle.update_options(handle, workflow_execution_options, %{})
                 end

    assert_raise ArgumentError, "unsupported option :reset_attempts for unpause", fn ->
      WorkflowHandle.unpause(handle, reset_attempts: true)
    end

    assert_raise ArgumentError,
                 "unsupported option :skip_archival for fetch_history_reverse",
                 fn -> WorkflowHandle.fetch_history_reverse(handle, skip_archival: true) end

    refute_receive {:rpc, _, _, _}
  end

  defp handle(responder) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }

    WorkflowHandle.new(connection,
      workflow_id: "workflow-id",
      run_id: "run-id",
      first_execution_run_id: "first-run-id",
      result_run_id: "run-id"
    )
  end

  defp event(id), do: %HistoryEvent{event_id: id}
end
