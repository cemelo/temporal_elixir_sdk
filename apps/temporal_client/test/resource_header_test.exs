defmodule Temporal.Client.ResourceHeaderTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.Update.V1.UpdateRef
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, ResourceHeader}

  test "Workflow RPCs name the Workflow, wherever the request keeps its id" do
    assert ResourceHeader.value(
             :start_workflow_execution,
             %WS.StartWorkflowExecutionRequest{workflow_id: "wf-1"}
           ) == "workflow:wf-1"

    assert ResourceHeader.value(:signal_workflow_execution, %WS.SignalWorkflowExecutionRequest{
             workflow_execution: %WorkflowExecution{workflow_id: "wf-2"}
           }) == "workflow:wf-2"

    assert ResourceHeader.value(:query_workflow, %WS.QueryWorkflowRequest{
             execution: %WorkflowExecution{workflow_id: "wf-3"}
           }) == "workflow:wf-3"

    assert ResourceHeader.value(
             :poll_workflow_execution_update,
             %WS.PollWorkflowExecutionUpdateRequest{
               update_ref: %UpdateRef{workflow_execution: %WorkflowExecution{workflow_id: "wf-4"}}
             }
           ) == "workflow:wf-4"
  end

  test "standalone Activities, Nexus operations and Schedules name themselves" do
    assert ResourceHeader.value(
             :start_activity_execution,
             %WS.StartActivityExecutionRequest{activity_id: "a-1"}
           ) == "activity:a-1"

    assert ResourceHeader.value(
             :poll_nexus_operation_execution,
             %WS.PollNexusOperationExecutionRequest{operation_id: "op-1"}
           ) == "nexus-operation:op-1"

    assert ResourceHeader.value(:patch_schedule, %WS.PatchScheduleRequest{schedule_id: "s-1"}) ==
             "schedule:s-1"
  end

  test "a request's own resource_id is sent verbatim" do
    assert ResourceHeader.value(
             :respond_workflow_task_completed,
             %WS.RespondWorkflowTaskCompletedRequest{resource_id: "workflow:wf-1"}
           ) == "workflow:wf-1"

    assert ResourceHeader.value(
             :record_worker_heartbeat,
             %WS.RecordWorkerHeartbeatRequest{resource_id: "worker:key"}
           ) == "worker:key"
  end

  test "no header for a request that names no resource, or names an empty one" do
    assert ResourceHeader.value(:list_namespaces, %WS.ListNamespacesRequest{}) == nil

    assert ResourceHeader.value(:start_workflow_execution, %WS.StartWorkflowExecutionRequest{}) ==
             nil

    assert ResourceHeader.value(:query_workflow, %WS.QueryWorkflowRequest{execution: nil}) == nil
  end

  test "put/3 adds the header to the call metadata without replacing a caller's own" do
    request = %WS.StartWorkflowExecutionRequest{workflow_id: "wf-1"}

    options = ResourceHeader.put([timeout: 5], :start_workflow_execution, request)
    assert options[:metadata] == %{"temporal-resource-id" => "workflow:wf-1"}
    assert options[:timeout] == 5

    explicit = [metadata: %{"temporal-resource-id" => "mine"}]
    assert ResourceHeader.put(explicit, :start_workflow_execution, request) == explicit

    assert ResourceHeader.put([], :list_namespaces, %WS.ListNamespacesRequest{}) == []
  end

  test "the header reaches the outgoing call options" do
    connection = %Connection{channel: nil, target: "test", namespace: "default", identity: "id"}
    request = %WS.StartWorkflowExecutionRequest{workflow_id: "wf-1"}

    call_options =
      Connection.call_options(
        connection,
        ResourceHeader.put([], :start_workflow_execution, request)
      )

    assert call_options
           |> Keyword.fetch!(:metadata)
           |> Map.new()
           |> Map.get("temporal-resource-id") ==
             "workflow:wf-1"
  end
end
