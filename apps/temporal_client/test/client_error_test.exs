defmodule Temporal.Client.ErrorTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Errordetails.V1, as: ErrorDetails
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Activity, ActivityHandle, Connection, Schedule, ScheduleHandle}
  alias Temporal.Client.{Nexus, NexusOperationHandle, Workflow, WorkflowHandle}
  alias Temporal.Client.Error

  defmodule RpcInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, responder), do: responder.(input)
  end

  defp connection(responder) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "ns",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, responder}]
    }
  end

  defp failing(status, message \\ "boom", details \\ nil) do
    fn _input -> {:error, %GRPC.RPCError{status: status, message: message, details: details}} end
  end

  defp any(module, message) do
    %Google.Protobuf.Any{
      type_url: "type.googleapis.com/" <> module.full_name(),
      value: module.encode(message)
    }
  end

  defp workflow_handle(responder) do
    WorkflowHandle.new(connection(responder), workflow_id: "wf-1", run_id: "run-1")
  end

  describe "status-based mapping" do
    test "NOT_FOUND on a Workflow handle names the execution" do
      assert {:error, error} = WorkflowHandle.describe(workflow_handle(failing(5)))

      assert %Error.WorkflowNotFoundError{workflow_id: "wf-1", run_id: "run-1", status: 5} = error
      assert %GRPC.RPCError{status: 5} = error.cause
    end

    test "ALREADY_EXISTS on a start names the Workflow type" do
      client = Workflow.new(connection(failing(6)))

      assert {:error, %Error.WorkflowExecutionAlreadyStartedError{} = error} =
               Workflow.start(client, "MyWorkflow", [], id: "wf-1", task_queue: "q")

      assert error.workflow_id == "wf-1"
      assert error.workflow_type == "MyWorkflow"
    end

    test "INVALID_ARGUMENT on a Query means the Query is not registered" do
      assert {:error, %Error.QueryNotRegisteredError{query_type: "state"}} =
               WorkflowHandle.query(workflow_handle(failing(3)), "state")
    end

    test "INVALID_ARGUMENT elsewhere stays a ServiceError" do
      assert {:error, %Error.ServiceError{status: 3}} =
               WorkflowHandle.signal(workflow_handle(failing(3)), "go")
    end

    test "Schedule statuses map to Schedule errors carrying the id" do
      handle = ScheduleHandle.new(connection(failing(5)), "sched-1")

      assert {:error, %Error.ScheduleNotFoundError{schedule_id: "sched-1"}} =
               ScheduleHandle.describe(handle)

      client = Schedule.new(connection(failing(6)))

      assert {:error, %Error.ScheduleAlreadyRunningError{schedule_id: "sched-1"}} =
               Schedule.create(client, "sched-1", %Temporal.Api.Schedule.V1.Schedule{})
    end

    test "Activity statuses map to Activity errors" do
      handle = ActivityHandle.new(connection(failing(5)), "act-1", "run-1")

      assert {:error, %Error.ActivityNotFoundError{activity_id: "act-1", run_id: "run-1"}} =
               ActivityHandle.describe(handle)

      client = Activity.new(connection(failing(6)))

      assert {:error, %Error.ActivityExecutionAlreadyStartedError{activity_id: "act-1"}} =
               Activity.start(client, "MyActivity", [], id: "act-1", task_queue: "q")
    end

    test "Nexus statuses map to Nexus operation errors" do
      handle = NexusOperationHandle.new(connection(failing(5)), "op-1")

      assert {:error, %Error.NexusOperationNotFoundError{operation_id: "op-1"}} =
               NexusOperationHandle.describe(handle)

      client = Nexus.new(connection(failing(6)))

      assert {:error, %Error.NexusOperationAlreadyStartedError{operation_id: "op-1"}} =
               Nexus.start(client, "e", "s", "o", :input, id: "op-1")
    end

    test "an unmapped status becomes a ServiceError keeping the transport error" do
      assert {:error, %Error.ServiceError{status: 13, message: "internal", cause: cause}} =
               WorkflowHandle.cancel(workflow_handle(failing(13, "internal")))

      assert %GRPC.RPCError{status: 13} = cause
    end

    test "results that are not gRPC errors pass through untouched" do
      assert {:error, {:already_typed, :reason}} =
               WorkflowHandle.describe(
                 workflow_handle(fn _ -> {:error, {:already_typed, :reason}} end)
               )
    end
  end

  describe "grpc-status-details-bin decoding" do
    test "NamespaceNotFoundFailure outranks the bare NOT_FOUND status" do
      details = [
        any(ErrorDetails.NamespaceNotFoundFailure, %ErrorDetails.NamespaceNotFoundFailure{
          namespace: "missing-ns"
        })
      ]

      assert {:error, %Error.NamespaceNotFoundError{namespace: "missing-ns"}} =
               WorkflowHandle.describe(workflow_handle(failing(5, "not found", details)))
    end

    test "WorkflowExecutionAlreadyStartedFailure carries the winning run id" do
      details = [
        any(
          ErrorDetails.WorkflowExecutionAlreadyStartedFailure,
          %ErrorDetails.WorkflowExecutionAlreadyStartedFailure{
            run_id: "existing-run",
            start_request_id: "req-1"
          }
        )
      ]

      client = Workflow.new(connection(failing(6, "already started", details)))

      assert {:error, %Error.WorkflowExecutionAlreadyStartedError{} = error} =
               Workflow.start(client, "MyWorkflow", [], id: "wf-1", task_queue: "q")

      assert error.run_id == "existing-run"
      assert error.start_request_id == "req-1"
      assert error.workflow_type == "MyWorkflow"
    end

    test "a detail this SDK cannot decode falls back to the status" do
      details = [
        %Google.Protobuf.Any{type_url: "type.googleapis.com/not.a.known.Type", value: <<1>>}
      ]

      assert {:error, %Error.WorkflowNotFoundError{}} =
               WorkflowHandle.describe(workflow_handle(failing(5, "not found", details)))
    end
  end

  describe "MultiOperationExecutionFailure unwrapping" do
    defp multi_operation_details(inner_details) do
      aborted =
        any(
          Temporal.Api.Failure.V1.MultiOperationExecutionAborted,
          %Temporal.Api.Failure.V1.MultiOperationExecutionAborted{}
        )

      statuses = [
        %ErrorDetails.MultiOperationExecutionFailure.OperationStatus{
          code: 6,
          message: "workflow already started",
          details: inner_details
        },
        %ErrorDetails.MultiOperationExecutionFailure.OperationStatus{
          code: 10,
          message: "aborted",
          details: [aborted]
        }
      ]

      [
        any(
          ErrorDetails.MultiOperationExecutionFailure,
          %ErrorDetails.MultiOperationExecutionFailure{
            statuses: statuses
          }
        )
      ]
    end

    test "reports the operation that actually failed, not the aborted sibling" do
      inner =
        any(
          ErrorDetails.WorkflowExecutionAlreadyStartedFailure,
          %ErrorDetails.WorkflowExecutionAlreadyStartedFailure{run_id: "existing-run"}
        )

      responder =
        failing(3, "MultiOperation could not be executed", multi_operation_details([inner]))

      client = Workflow.new(connection(responder))

      assert {:error, %Error.WorkflowExecutionAlreadyStartedError{} = error} =
               Workflow.start_update_with_start(client, "MyWorkflow", "bump",
                 id: "wf-1",
                 task_queue: "q"
               )

      assert error.run_id == "existing-run"
      assert error.message == "workflow already started"
    end

    test "an operation status with no recognised detail still maps by its own code" do
      responder = failing(3, "MultiOperation could not be executed", multi_operation_details([]))
      client = Workflow.new(connection(responder))

      assert {:error, %Error.WorkflowExecutionAlreadyStartedError{workflow_id: "wf-1"}} =
               Workflow.start_update_with_start(client, "MyWorkflow", "bump",
                 id: "wf-1",
                 task_queue: "q"
               )
    end
  end

  describe "grpc_status/1" do
    test "reads the status through a typed error's cause" do
      error = %Error.ServiceError{status: 14, cause: %GRPC.RPCError{status: 14, message: "x"}}

      assert Error.grpc_status(error) == 14
      assert Error.grpc_status(%GRPC.RPCError{status: 4, message: "x"}) == 4
      assert Error.grpc_status(:timeout) == nil
    end

    test "a retryable long poll is still retried once its error is typed" do
      call = start_supervised!({Agent, fn -> 0 end})

      responder = fn _input ->
        case Agent.get_and_update(call, &{&1, &1 + 1}) do
          0 ->
            {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}

          _ ->
            {:ok,
             %WS.GetWorkflowExecutionHistoryResponse{
               history: %Temporal.Api.History.V1.History{
                 events: [
                   %Temporal.Api.History.V1.HistoryEvent{
                     attributes:
                       {:workflow_execution_completed_event_attributes,
                        %Temporal.Api.History.V1.WorkflowExecutionCompletedEventAttributes{
                          result:
                            Temporal.Common.DataConverter.encode(
                              Temporal.Common.DataConverter.Default,
                              ["done"]
                            )
                        }}
                   }
                 ]
               }
             }}
        end
      end

      assert {:ok, "done"} = WorkflowHandle.result(workflow_handle(responder), timeout: 1_000)
      assert Agent.get(call, & &1) == 2
    end
  end

  describe "the remaining public clients map their errors too" do
    test "Batch" do
      client = Temporal.Client.Batch.new(connection(failing(13, "internal")))

      assert {:error, %Error.ServiceError{status: 13, message: "internal"} = error} =
               Temporal.Client.Batch.list(client, %WS.ListBatchOperationsRequest{})

      assert %GRPC.RPCError{status: 13} = error.cause
    end

    test "TaskQueue" do
      client = Temporal.Client.TaskQueue.new(connection(failing(5, "no such queue")))

      assert {:error, %Error.ServiceError{status: 5}} =
               Temporal.Client.TaskQueue.describe(client, "queue")
    end

    test "Operator" do
      client = Temporal.Client.Operator.new(connection(failing(7, "denied")))

      assert {:error, %Error.ServiceError{status: 7}} =
               Temporal.Client.Operator.list_search_attributes(
                 client,
                 %Temporal.Api.Operatorservice.V1.ListSearchAttributesRequest{}
               )
    end

    test "Deployment" do
      client = Temporal.Client.Deployment.new(connection(failing(5, "no such deployment")))

      assert {:error, %Error.ServiceError{status: 5}} =
               Temporal.Client.Deployment.describe(client, "orders")
    end

    test "and a structured NamespaceNotFound detail still maps, whatever the client" do
      detail =
        any(
          ErrorDetails.NamespaceNotFoundFailure,
          %ErrorDetails.NamespaceNotFoundFailure{namespace: "missing"}
        )

      client = Temporal.Client.Operator.new(connection(failing(5, "boom", [detail])))

      assert {:error, %Error.NamespaceNotFoundError{namespace: "missing"}} =
               Temporal.Client.Operator.list_search_attributes(
                 client,
                 %Temporal.Api.Operatorservice.V1.ListSearchAttributesRequest{}
               )
    end
  end
end
