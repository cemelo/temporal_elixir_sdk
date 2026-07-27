defmodule Temporal.Client.WorkflowUpdateWithStartTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.Update.V1.{Outcome, UpdateRef}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, Workflow, WorkflowHandle, WorkflowUpdateHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      responder.(input)
    end
  end

  defmodule TestWorkflow do
    def __temporal_workflow_type__, do: "update-with-start-workflow"
  end

  test "orders generated operation oneofs and applies existing request conversion" do
    response =
      multi_operation_response(
        start_run_id: "new-run-id",
        update_run_id: "update-run-id",
        started: true,
        update_id: "update-id"
      )

    connection = connection(fn _input -> {:ok, response} end, codecs: true)
    client = Workflow.new(connection)

    assert {:ok,
            {%WorkflowHandle{
               workflow_id: "workflow-id",
               run_id: "new-run-id",
               first_execution_run_id: "new-run-id",
               result_run_id: "new-run-id"
             },
             %WorkflowUpdateHandle{
               workflow_id: "workflow-id",
               run_id: "update-run-id",
               update_id: "update-id",
               outcome: nil
             }}} =
             Workflow.start_update_with_start(
               client,
               TestWorkflow,
               [:workflow_arg],
               :initialize,
               [:update_arg],
               id: "workflow-id",
               task_queue: "task-queue",
               namespace: "other-namespace",
               request_id: "start-request-id",
               update_id: "update-id",
               headers: %{trace: "trace-id"},
               memo: %{phase: "initializing"},
               metadata: %{"request-metadata" => "value"},
               timeout: 1_234
             )

    assert_receive {:rpc, :execute_multi_operation,
                    %WS.ExecuteMultiOperationRequest{
                      namespace: "other-namespace",
                      resource_id: "workflow-id",
                      operations: [
                        %WS.ExecuteMultiOperationRequest.Operation{
                          operation:
                            {:start_workflow, %WS.StartWorkflowExecutionRequest{} = start_request}
                        },
                        %WS.ExecuteMultiOperationRequest.Operation{
                          operation:
                            {:update_workflow,
                             %WS.UpdateWorkflowExecutionRequest{} = update_request}
                        }
                      ]
                    }, rpc_options}

    assert start_request.namespace == "other-namespace"
    assert start_request.workflow_id == "workflow-id"
    assert start_request.workflow_type.name == "update-with-start-workflow"
    assert start_request.task_queue.name == "task-queue"
    assert start_request.request_id == "start-request-id"

    assert start_request.workflow_id_conflict_policy ==
             :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING

    assert Connection.decode(connection, start_request.input) == [:workflow_arg]
    assert hd(start_request.input.payloads).metadata["encoding"] == "binary/zlib"
    assert Connection.decode_one(connection, start_request.memo.fields["phase"]) == "initializing"
    assert Connection.decode_one(connection, start_request.header.fields["trace"]) == "trace-id"

    assert update_request.namespace == start_request.namespace

    assert update_request.workflow_execution == %WorkflowExecution{
             workflow_id: "workflow-id",
             run_id: ""
           }

    assert update_request.first_execution_run_id == ""
    assert update_request.request.meta.update_id == "update-id"
    assert update_request.request.meta.identity == "client-identity"
    assert update_request.request.input.name == "initialize"
    assert Connection.decode(connection, update_request.request.input.args) == [:update_arg]

    assert Connection.decode_one(
             connection,
             update_request.request.input.header.fields["trace"]
           ) == "trace-id"

    assert update_request.wait_policy.lifecycle_stage ==
             :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED

    assert rpc_options[:metadata] == %{"request-metadata" => "value"}
    assert rpc_options[:timeout] == 1_234
  end

  test "does not invent a first run ID when the start operation selects an existing Workflow" do
    response =
      multi_operation_response(
        workflow_id: "existing-workflow-id",
        start_run_id: "existing-run-id",
        update_run_id: "existing-update-run-id",
        started: false,
        update_id: "existing-update-id"
      )

    client = Workflow.new(connection(fn _input -> {:ok, response} end))

    assert {:ok,
            {%WorkflowHandle{
               workflow_id: "existing-workflow-id",
               run_id: "existing-run-id",
               first_execution_run_id: "",
               result_run_id: "existing-run-id"
             },
             %WorkflowUpdateHandle{
               workflow_id: "existing-workflow-id",
               run_id: "existing-update-run-id",
               update_id: "existing-update-id"
             }}} =
             Workflow.start_update_with_start(client, "workflow", "update",
               id: "existing-workflow-id",
               task_queue: "task-queue",
               update_id: "existing-update-id",
               wait_for_stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
             )
  end

  test "execute convenience requests completion and preserves a list-valued Update result" do
    result = ["first", %{second: 2}]

    responder = fn input ->
      outcome = %Outcome{value: {:success, Connection.encode(input.connection, [result])}}

      {:ok,
       multi_operation_response(
         start_run_id: "run-id",
         update_run_id: "run-id",
         started: true,
         update_id: "update-id",
         stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED,
         outcome: outcome
       )}
    end

    connection = connection(responder, codecs: true)
    client = Workflow.new(connection)

    assert {:ok, ^result} =
             Workflow.execute_update_with_start(
               client,
               "workflow",
               [:workflow_arg],
               "update",
               [:update_arg],
               id: "workflow-id",
               task_queue: "task-queue",
               update_id: "update-id"
             )

    assert_receive {:rpc, :execute_multi_operation,
                    %WS.ExecuteMultiOperationRequest{
                      operations: [
                        %WS.ExecuteMultiOperationRequest.Operation{
                          operation: {:start_workflow, %WS.StartWorkflowExecutionRequest{}}
                        },
                        %WS.ExecuteMultiOperationRequest.Operation{
                          operation:
                            {:update_workflow,
                             %WS.UpdateWorkflowExecutionRequest{} = update_request}
                        }
                      ]
                    }, _options}

    assert update_request.wait_policy.lifecycle_stage ==
             :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED

    refute_receive {:rpc, :poll_workflow_execution_update, _, _}
  end

  test "returns an explicit error for missing or malformed operation responses" do
    start_response = %WS.StartWorkflowExecutionResponse{run_id: "run-id", started: true}

    responses = [
      %WS.ExecuteMultiOperationResponse.Response{
        response: {:start_workflow, start_response}
      }
    ]

    malformed_response = %WS.ExecuteMultiOperationResponse{responses: responses}
    client = Workflow.new(connection(fn _input -> {:ok, malformed_response} end))

    assert {:error,
            {:malformed_execute_multi_operation_response,
             {:expected_start_and_update_operation_responses, ^responses}}} =
             Workflow.start_update_with_start(client, "workflow", "update",
               id: "workflow-id",
               task_queue: "task-queue"
             )
  end

  test "rejects an Update response that references another Workflow ID" do
    response =
      multi_operation_response(
        start_run_id: "run-id",
        update_run_id: "run-id",
        started: true,
        workflow_id: "other-workflow-id",
        update_id: "update-id"
      )

    client = Workflow.new(connection(fn _input -> {:ok, response} end))

    assert {:error,
            {:malformed_execute_multi_operation_response,
             {:update_workflow_id_mismatch,
              %{expected: "workflow-id", actual: "other-workflow-id"}}}} =
             Workflow.start_update_with_start(client, "workflow", "update",
               id: "workflow-id",
               task_queue: "task-queue",
               update_id: "update-id"
             )
  end

  test "rejects an Update response that references another Update ID" do
    response =
      multi_operation_response(
        start_run_id: "run-id",
        update_run_id: "run-id",
        started: true,
        update_id: "other-update-id"
      )

    client = Workflow.new(connection(fn _input -> {:ok, response} end))

    assert {:error,
            {:malformed_execute_multi_operation_response,
             {:update_id_mismatch, %{expected: "requested-update-id", actual: "other-update-id"}}}} =
             Workflow.start_update_with_start(client, "workflow", "update",
               id: "workflow-id",
               task_queue: "task-queue",
               update_id: "requested-update-id"
             )
  end

  test "rejects ExecuteMultiOperation start restrictions before the RPC" do
    client =
      Workflow.new(connection(fn input -> flunk("unexpected RPC: #{inspect(input.rpc)}") end))

    assert_raise ArgumentError,
                 "unsupported option :request_eager_execution: start_update_with_start does not support eager Workflow execution",
                 fn ->
                   Workflow.start_update_with_start(client, "workflow", "update",
                     id: "workflow-id",
                     task_queue: "task-queue",
                     request_eager_execution: true
                   )
                 end

    for {option, value} <- [cron_schedule: "* * * * *", start_delay: {1, :second}] do
      assert_raise ArgumentError,
                   "unsupported option #{inspect(option)} for start_update_with_start",
                   fn ->
                     options =
                       Keyword.put([id: "workflow-id", task_queue: "task-queue"], option, value)

                     Workflow.start_update_with_start(client, "workflow", "update", options)
                   end
    end

    refute_receive {:rpc, _, _, _}
  end

  defp connection(responder, options \\ []) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-identity",
      data_converter: Temporal.Common.DataConverter.Default,
      payload_codecs:
        if(Keyword.get(options, :codecs, false),
          do: [Temporal.Common.PayloadCodec.Zlib],
          else: []
        ),
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }
  end

  defp multi_operation_response(options) do
    workflow_id = Keyword.get(options, :workflow_id, "workflow-id")
    update_id = Keyword.fetch!(options, :update_id)

    start_response = %WS.StartWorkflowExecutionResponse{
      run_id: Keyword.fetch!(options, :start_run_id),
      started: Keyword.fetch!(options, :started)
    }

    update_response = %WS.UpdateWorkflowExecutionResponse{
      update_ref: %UpdateRef{
        workflow_execution: %WorkflowExecution{
          workflow_id: workflow_id,
          run_id: Keyword.fetch!(options, :update_run_id)
        },
        update_id: update_id
      },
      stage:
        Keyword.get(
          options,
          :stage,
          :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
        ),
      outcome: Keyword.get(options, :outcome)
    }

    %WS.ExecuteMultiOperationResponse{
      responses: [
        %WS.ExecuteMultiOperationResponse.Response{
          response: {:start_workflow, start_response}
        },
        %WS.ExecuteMultiOperationResponse.Response{
          response: {:update_workflow, update_response}
        }
      ]
    }
  end
end
