defmodule Temporal.Client.WorkflowSignalWithStartTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, Workflow, WorkflowHandle, WorkflowUpdateHandle}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, {owner, response}) do
      send(owner, {:rpc, input.rpc, input.request, input.options})
      {:ok, response}
    end
  end

  defmodule TestWorkflow do
    def __temporal_workflow_type__, do: "signal-with-start-workflow"
  end

  test "converts Workflow and Signal inputs and returns a response-derived handle" do
    connection = connection()
    client = Workflow.new(connection)
    search_key = Temporal.Common.SearchAttributes.key("CustomKeywordField", :keyword)
    priority = %Temporal.Api.Common.V1.Priority{}
    versioning_override = %Temporal.Api.Workflow.V1.VersioningOverride{}
    user_metadata = %Temporal.Api.Sdk.V1.UserMetadata{}
    time_skipping_config = %Temporal.Api.Common.V1.TimeSkippingConfig{}
    link = %Temporal.Api.Common.V1.Link{}

    assert {:ok,
            %WorkflowHandle{
              workflow_id: "workflow-id",
              run_id: "response-run-id",
              first_execution_run_id: "response-run-id",
              result_run_id: "response-run-id"
            }} =
             Workflow.signal_with_start(
               client,
               TestWorkflow,
               [:workflow_arg_1, :workflow_arg_2],
               :initialize,
               [:signal_arg_1, :signal_arg_2, :signal_arg_3],
               id: "workflow-id",
               task_queue: "task-queue",
               namespace: "other-namespace",
               request_id: "request-id",
               execution_timeout: {60, :second},
               run_timeout: {45, :second},
               task_timeout: {7, :second},
               id_reuse_policy: :WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
               retry_policy: [maximum_attempts: 4],
               memo: %{phase: "initializing"},
               search_attributes: %{search_key => "signal-with-start"},
               headers: %{trace: "trace-id", auth: "token"},
               start_delay: {3, :second},
               priority: priority,
               versioning_override: versioning_override,
               user_metadata: user_metadata,
               links: [link],
               time_skipping_config: time_skipping_config,
               metadata: %{"request-metadata" => "value"},
               timeout: 1_234
             )

    assert_receive {:rpc, :signal_with_start_workflow_execution,
                    %WS.SignalWithStartWorkflowExecutionRequest{} = request, rpc_options}

    assert request.namespace == "other-namespace"
    assert request.workflow_id == "workflow-id"
    assert request.workflow_type.name == "signal-with-start-workflow"
    assert request.task_queue.name == "task-queue"
    assert request.task_queue.kind == :TASK_QUEUE_KIND_NORMAL
    assert request.identity == "client-identity"
    assert request.request_id == "request-id"
    assert request.workflow_id_reuse_policy == :WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE
    assert request.workflow_id_conflict_policy == :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
    assert request.signal_name == "initialize"

    assert length(request.input.payloads) == 2
    assert Connection.decode(connection, request.input) == [:workflow_arg_1, :workflow_arg_2]
    assert length(request.signal_input.payloads) == 3

    assert Connection.decode(connection, request.signal_input) == [
             :signal_arg_1,
             :signal_arg_2,
             :signal_arg_3
           ]

    assert request.workflow_execution_timeout.seconds == 60
    assert request.workflow_run_timeout.seconds == 45
    assert request.workflow_task_timeout.seconds == 7
    assert request.workflow_start_delay.seconds == 3
    assert request.retry_policy.maximum_attempts == 4

    assert Connection.decode_one(connection, request.memo.fields["phase"]) == "initializing"
    assert map_size(request.header.fields) == 2
    assert Connection.decode_one(connection, request.header.fields["trace"]) == "trace-id"
    assert Connection.decode_one(connection, request.header.fields["auth"]) == "token"
    assert request.search_attributes.indexed_fields["CustomKeywordField"]
    assert request.priority == priority
    assert request.versioning_override == versioning_override
    assert request.user_metadata == user_metadata
    assert request.links == [link]
    assert request.time_skipping_config == time_skipping_config
    assert Keyword.fetch!(rpc_options, :timeout) == 1_234
    assert Keyword.fetch!(rpc_options, :metadata) == %{"request-metadata" => "value"}
  end

  test "does not invent the chain's first run ID when an existing Workflow is signaled" do
    connection = connection(started: false, run_id: "existing-run-id")
    client = Workflow.new(connection)

    assert {:ok,
            %WorkflowHandle{
              workflow_id: "existing-workflow-id",
              run_id: "existing-run-id",
              first_execution_run_id: "",
              result_run_id: "existing-run-id"
            }} =
             Workflow.signal_with_start(
               client,
               "workflow",
               [:workflow_arg],
               "signal",
               id: "existing-workflow-id",
               task_queue: "task-queue"
             )

    assert_receive {:rpc, :signal_with_start_workflow_execution,
                    %WS.SignalWithStartWorkflowExecutionRequest{} = request, _options}

    assert length(request.input.payloads) == 1
    assert request.signal_input.payloads == []
  end

  test "rejects eager and start-only options before sending an RPC" do
    client = Workflow.new(connection())

    assert_raise ArgumentError,
                 "unsupported option :request_eager_execution: signal_with_start does not support eager Workflow execution",
                 fn ->
                   Workflow.signal_with_start(client, "workflow", "signal",
                     id: "workflow-id",
                     task_queue: "task-queue",
                     request_eager_execution: true
                   )
                 end

    for option <- [:request_eager_execution, :completion_callbacks, :on_conflict_options] do
      assert_raise ArgumentError,
                   "unsupported option #{inspect(option)} for signal_with_start",
                   fn ->
                     options =
                       Keyword.put(
                         [id: "workflow-id", task_queue: "task-queue"],
                         option,
                         false
                       )

                     Workflow.signal_with_start(client, "workflow", "signal", options)
                   end
    end

    refute_receive {:rpc, _, _, _}
  end

  test "retrieves Update handles with exact IDs and without an RPC" do
    connection = connection()
    client = Workflow.new(connection)

    assert %WorkflowUpdateHandle{
             connection: ^connection,
             workflow_id: "workflow-id",
             run_id: "run-id",
             update_id: "update-id",
             outcome: nil
           } = Workflow.get_update_handle(client, "workflow-id", "update-id", run_id: "run-id")

    workflow_handle = Workflow.get_handle(client, "other-workflow-id", "other-run-id")

    assert %WorkflowUpdateHandle{
             connection: ^connection,
             workflow_id: "other-workflow-id",
             run_id: "other-run-id",
             update_id: "other-update-id",
             outcome: nil
           } = WorkflowHandle.get_update_handle(workflow_handle, "other-update-id")

    refute_receive {:rpc, _, _, _}
  end

  defp connection(options \\ []) do
    response = %WS.SignalWithStartWorkflowExecutionResponse{
      run_id: Keyword.get(options, :run_id, "response-run-id"),
      started: Keyword.get(options, :started, true)
    }

    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-identity",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, {self(), response}}]
    }
  end
end
