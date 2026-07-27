defmodule Temporal.Client.SerializationContextScopingTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, Memo, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Update.V1.Outcome
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Activity, ActivityHandle, AsyncActivity, Connection}
  alias Temporal.Client.{Nexus, NexusOperationHandle}
  alias Temporal.Client.{Schedule, ScheduleHandle, Workflow, WorkflowHandle}
  alias Temporal.Client.WorkflowUpdateHandle
  alias Temporal.Common.Test.RecordingCodec

  defmodule RpcInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, responder), do: responder.(input)
  end

  setup do
    RecordingCodec.reset()
    :ok
  end

  defp connection(responder \\ fn _ -> {:ok, %{}} end) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "ns",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      payload_codecs: [RecordingCodec],
      interceptors: [{RpcInterceptor, responder}]
    }
  end

  defp contexts(direction) do
    for {^direction, context} <- RecordingCodec.contexts(), do: context
  end

  defp payload(value) do
    %Temporal.Api.Common.V1.Payloads{payloads: [payload]} =
      Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, [value])

    payload
  end

  defp payloads(values),
    do: Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, values)

  describe "a Workflow memo travels under one context" do
    setup do
      execution_info = %Temporal.Api.Workflow.V1.WorkflowExecutionInfo{
        execution: %WorkflowExecution{workflow_id: "wf-1", run_id: "run-1"},
        type: %WorkflowType{name: "MyWorkflow"},
        memo: %Memo{fields: %{"owner" => payload("billing")}}
      }

      {:ok, execution_info: execution_info}
    end

    test "start encodes it under {namespace, workflow_id}" do
      responder = fn _ -> {:ok, %WS.StartWorkflowExecutionResponse{run_id: "run-1"}} end
      client = Workflow.new(connection(responder))

      assert {:ok, _} =
               Workflow.start(client, "MyWorkflow", [:arg],
                 id: "wf-1",
                 task_queue: "queue",
                 memo: %{owner: "billing"}
               )

      assert [input_context, memo_context] = contexts(:encode)
      assert memo_context == input_context
      assert memo_context.namespace == "ns"
      assert memo_context.workflow_id == "wf-1"
      assert memo_context.run_id == nil
    end

    test "describe decodes it under the same context, run id and all", %{
      execution_info: execution_info
    } do
      responder = fn _ ->
        {:ok, %WS.DescribeWorkflowExecutionResponse{workflow_execution_info: execution_info}}
      end

      handle = WorkflowHandle.new(connection(responder), workflow_id: "wf-1", run_id: "run-1")

      assert {:ok, %{memo: %{"owner" => "billing"}}} = WorkflowHandle.describe(handle)

      assert [context] = contexts(:decode)
      assert context.namespace == "ns"
      assert context.workflow_id == "wf-1"
      assert context.run_id == nil
    end

    test "list decodes it under the listed execution's own context", %{
      execution_info: execution_info
    } do
      responder = fn _ ->
        {:ok, %WS.ListWorkflowExecutionsResponse{executions: [execution_info]}}
      end

      client = Workflow.new(connection(responder))

      assert {:ok, %{executions: [%{memo: %{"owner" => "billing"}}]}} = Workflow.list(client)

      assert [context] = contexts(:decode)
      assert context.namespace == "ns"
      assert context.workflow_id == "wf-1"
      assert context.run_id == nil
    end
  end

  describe "a standalone Activity's input travels under one context" do
    test "start encodes it under {activity_id, activity_type, task_queue}" do
      responder = fn _ -> {:ok, %WS.StartActivityExecutionResponse{run_id: "run-1"}} end
      client = Activity.new(connection(responder))

      assert {:ok, _} =
               Activity.start(client, "Charge", [42], id: "act-1", task_queue: "queue")

      assert [context] = contexts(:encode)
      assert context.namespace == "ns"

      assert context.activity_id == "act-1"
      assert context.activity_type == "Charge"
      assert context.task_queue == "queue"
    end

    test "describe decodes it under the same context, filling in from the response" do
      info = %Temporal.Api.Activity.V1.ActivityExecutionInfo{
        activity_id: "act-1",
        run_id: "run-1",
        activity_type: %ActivityType{name: "Charge"},
        task_queue: "queue"
      }

      responder = fn _ ->
        {:ok, %WS.DescribeActivityExecutionResponse{info: info, input: payloads([42])}}
      end

      handle = ActivityHandle.new(connection(responder), "act-1", "run-1")

      assert {:ok, %{input: 42}} = ActivityHandle.describe(handle)

      assert [context] = contexts(:decode)
      assert context.activity_id == "act-1"
      assert context.activity_type == "Charge"
      assert context.task_queue == "queue"
      assert context.run_id == nil
    end

    test "a handle that knows its type and queue decodes a result under the start context" do
      outcome = %Temporal.Api.Activity.V1.ActivityExecutionOutcome{
        value: {:result, payloads([42])}
      }

      responder = fn _ -> {:ok, %WS.PollActivityExecutionResponse{outcome: outcome}} end

      handle =
        ActivityHandle.new(connection(responder), "act-1", "run-1",
          activity_type: "Charge",
          task_queue: "queue"
        )

      assert {:ok, 42} = ActivityHandle.result(handle)

      assert [context] = contexts(:decode)
      assert context.activity_id == "act-1"
      assert context.activity_type == "Charge"
      assert context.task_queue == "queue"
    end
  end

  describe "a Nexus operation's input travels under one context" do
    test "start encodes and describe decodes under the same endpoint context" do
      responder = fn _ ->
        {:ok, %WS.StartNexusOperationExecutionResponse{run_id: "run-1", started: true}}
      end

      client = Nexus.new(connection(responder))

      assert {:ok, _} =
               Nexus.start(client, "payments", "billing", "charge", %{amount: 5}, id: "op-1")

      assert [encode_context] = contexts(:encode)
      RecordingCodec.reset()

      info = %Temporal.Api.Nexus.V1.NexusOperationExecutionInfo{
        operation_id: "op-1",
        run_id: "run-1",
        endpoint: "payments",
        service: "billing",
        operation: "charge"
      }

      describe_responder = fn _ ->
        {:ok,
         %WS.DescribeNexusOperationExecutionResponse{info: info, input: payload(%{amount: 5})}}
      end

      handle = NexusOperationHandle.new(connection(describe_responder), "op-1")

      assert {:ok, _} = NexusOperationHandle.describe(handle)

      assert [decode_context] = contexts(:decode)
      assert decode_context.nexus_endpoint == "payments"
      assert decode_context == encode_context
    end
  end

  describe "a Schedule memo travels under one context" do
    test "create, describe, and list all use the Namespace context" do
      client = Schedule.new(connection())

      assert {:ok, _} =
               Schedule.create(client, "sched-1", %Temporal.Api.Schedule.V1.Schedule{},
                 memo: %{owner: "billing"}
               )

      assert [encode_context] = contexts(:encode)
      RecordingCodec.reset()

      memo = %Memo{fields: %{"owner" => payload("billing")}}

      describe = fn _ -> {:ok, %WS.DescribeScheduleResponse{memo: memo}} end
      handle = ScheduleHandle.new(connection(describe), "sched-1")
      assert {:ok, %{memo: %{"owner" => "billing"}}} = ScheduleHandle.describe(handle)
      assert [describe_context] = contexts(:decode)
      RecordingCodec.reset()

      entry = %Temporal.Api.Schedule.V1.ScheduleListEntry{schedule_id: "sched-1", memo: memo}
      list = fn _ -> {:ok, %WS.ListSchedulesResponse{schedules: [entry]}} end
      assert {:ok, _} = Schedule.list(Schedule.new(connection(list)))
      assert [list_context] = contexts(:decode)

      assert describe_context == encode_context
      assert list_context == encode_context
      assert encode_context.namespace == "ns"
    end
  end

  describe "a per-call :namespace override" do
    test "moves the codec context with the request rather than desynchronising it" do
      responder = fn _ -> {:ok, %WS.StartWorkflowExecutionResponse{run_id: "run-1"}} end
      client = Workflow.new(connection(responder))

      assert {:ok, _} =
               Workflow.start(client, "MyWorkflow", [:arg],
                 id: "wf-1",
                 task_queue: "queue",
                 namespace: "other"
               )

      assert [context] = contexts(:encode)
      assert context.namespace == "other"
    end
  end

  describe "Workflow Update" do
    test "arguments are scoped to the execution they address" do
      responder = fn _input ->
        {:ok,
         %WS.UpdateWorkflowExecutionResponse{
           update_ref: %Temporal.Api.Update.V1.UpdateRef{
             workflow_execution: %Temporal.Api.Common.V1.WorkflowExecution{
               workflow_id: "wf-1",
               run_id: "run-1"
             },
             update_id: "update-1"
           }
         }}
      end

      handle = WorkflowHandle.new(connection(responder), workflow_id: "wf-1", run_id: "run-1")

      assert {:ok, _} =
               WorkflowHandle.start_update(handle, "bump", [42], update_id: "update-1")

      assert [context] = contexts(:encode)
      assert context.namespace == "ns"
      assert context.workflow_id == "wf-1"
      assert context.run_id == "run-1"
    end

    test "the outcome is decoded under the same context the arguments were encoded with" do
      outcome = %Outcome{
        value:
          {:success,
           Temporal.Common.DataConverter.encode(Temporal.Common.DataConverter.Default, ["done"])}
      }

      handle =
        WorkflowUpdateHandle.new(connection(),
          workflow_id: "wf-1",
          run_id: "run-1",
          update_id: "update-1",
          outcome: outcome
        )

      assert {:ok, "done"} = WorkflowUpdateHandle.result(handle)

      assert [context] = contexts(:decode)
      assert context.workflow_id == "wf-1"
      assert context.run_id == "run-1"
    end
  end

  describe "signal_with_start/6" do
    test "the signal and the Workflow input share one context" do
      responder = fn _input ->
        {:ok, %WS.SignalWithStartWorkflowExecutionResponse{run_id: "run-1", started: true}}
      end

      client = Workflow.new(connection(responder))
      options = [id: "wf-1", task_queue: "queue"]

      assert {:ok, _} =
               Workflow.signal_with_start(
                 client,
                 "MyWorkflow",
                 [:workflow_arg],
                 "go",
                 [:signal_arg],
                 options
               )

      assert [workflow_input, signal_input] = contexts(:encode)
      assert workflow_input.workflow_id == "wf-1"
      assert signal_input.workflow_id == "wf-1"
      assert signal_input == workflow_input
    end
  end

  describe "Schedule action" do
    test "the action's input and memo are scoped to the Workflow the Schedule will start" do
      client = Schedule.new(connection())

      assert {:ok, _} =
               Schedule.create(client, "sched-1",
                 spec: [intervals: [{1, :hour}]],
                 action: [
                   workflow: "ReportWorkflow",
                   id: "report-1",
                   task_queue: "reports",
                   args: [:daily],
                   memo: %{owner: "billing"}
                 ]
               )

      assert [input_context, memo_context] = contexts(:encode)

      for context <- [input_context, memo_context] do
        assert context.namespace == "ns"
        assert context.workflow_id == "report-1"
        assert context.workflow_type == "ReportWorkflow"
        assert context.task_queue == "reports"
      end
    end
  end

  describe "AsyncActivity" do
    test "by-id completions derive an Activity context from their ids" do
      client = AsyncActivity.new(connection())

      assert {:ok, _} =
               AsyncActivity.complete_by_id(client, "act-1", :result,
                 workflow_id: "wf-1",
                 run_id: "run-1",
                 activity_type: "Charge",
                 task_queue: "queue"
               )

      assert [context] = contexts(:encode)
      assert context.namespace == "ns"
      assert context.activity_id == "act-1"
      assert context.workflow_id == "wf-1"
      assert context.run_id == "run-1"
      assert context.activity_type == "Charge"
      assert context.task_queue == "queue"
    end

    test "a standalone Activity keeps its own id without inventing a Workflow" do
      client = AsyncActivity.new(connection())

      assert {:ok, _} = AsyncActivity.heartbeat_by_id(client, "act-1", [:progress])

      assert [context] = contexts(:encode)
      assert context.activity_id == "act-1"
      assert context.workflow_id == nil
    end

    test "failures scope both the failure conversion and the heartbeat details" do
      client = AsyncActivity.new(connection())

      assert {:ok, _} =
               AsyncActivity.fail_by_id(client, "act-1", %RuntimeError{message: "nope"},
                 workflow_id: "wf-1",
                 last_heartbeat_details: [:partial]
               )

      contexts = contexts(:encode)
      assert contexts != []
      assert Enum.all?(contexts, &(&1.activity_id == "act-1"))
      assert Enum.all?(contexts, &(&1.workflow_id == "wf-1"))
    end

    test "task-token calls take the context explicitly, since the token cannot be decoded" do
      client = AsyncActivity.new(connection())

      assert {:ok, _} =
               AsyncActivity.complete(client, "opaque-token", :result,
                 serialization_context: [workflow_id: "wf-1", activity_id: "act-1"]
               )

      assert [context] = contexts(:encode)
      assert context.workflow_id == "wf-1"
      assert context.activity_id == "act-1"
    end

    test "a task-token call without one is still scoped to the Namespace" do
      client = AsyncActivity.new(connection())

      assert {:ok, _} = AsyncActivity.complete(client, "opaque-token", :result)

      assert [context] = contexts(:encode)
      assert context.namespace == "ns"
      assert context.activity_id == nil
    end
  end
end
