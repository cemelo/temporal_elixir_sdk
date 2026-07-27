defmodule Temporal.Client.ReadDecodingTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Activity.V1, as: ActivityApi
  alias Temporal.Api.Common.V1.{Memo, WorkflowExecution, WorkflowType}
  alias Temporal.Api.Nexus.V1, as: NexusApi
  alias Temporal.Api.Schedule.V1, as: ScheduleApi
  alias Temporal.Api.Workflow.V1.WorkflowExecutionInfo
  alias Temporal.Api.Workflowservice.V1, as: WS

  alias Temporal.Client.{
    Activity,
    ActivityHandle,
    Connection,
    Nexus,
    NexusOperationHandle,
    Schedule,
    ScheduleHandle,
    Workflow,
    WorkflowHandle
  }

  defmodule ReversingCodec do
    @moduledoc false

    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context), do: {:ok, Enum.map(payloads, &flip/1)}

    @impl true
    def decode(payloads, _context), do: {:ok, Enum.map(payloads, &flip/1)}

    defp flip(%{data: data} = payload) do
      %{payload | data: data |> :binary.bin_to_list() |> Enum.reverse() |> :binary.list_to_bin()}
    end
  end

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
      payload_codecs: [ReversingCodec],
      interceptors: [{RpcInterceptor, responder}]
    }
  end

  defp encoded_memo(connection, values) do
    %Memo{
      fields:
        Map.new(values, fn {key, value} ->
          {to_string(key), Connection.encode_one(connection, value)}
        end)
    }
  end

  defp search_attributes,
    do: Temporal.Common.SearchAttributes.to_proto(%{"CustomKeywordField" => "urgent"})

  describe "WorkflowHandle.describe/2" do
    test "decodes a codec-encoded memo instead of handing back ciphertext" do
      reference = connection(fn _ -> {:ok, %{}} end)
      memo = encoded_memo(reference, %{"phase" => "secret"})

      refute memo.fields["phase"].data =~ "secret"

      responder = fn _input ->
        {:ok,
         %WS.DescribeWorkflowExecutionResponse{
           workflow_execution_info: %WorkflowExecutionInfo{
             execution: %WorkflowExecution{workflow_id: "wf-1", run_id: "run-1"},
             type: %WorkflowType{name: "MyWorkflow"},
             task_queue: "queue",
             status: :WORKFLOW_EXECUTION_STATUS_RUNNING,
             history_length: 12,
             start_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000, nanos: 0},
             memo: memo,
             search_attributes: search_attributes()
           }
         }}
      end

      handle =
        WorkflowHandle.new(connection(responder), workflow_id: "wf-1", run_id: "run-1")

      assert {:ok, description} = WorkflowHandle.describe(handle)

      assert description.memo == %{"phase" => "secret"}
      assert description.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert description.workflow_id == "wf-1"
      assert description.workflow_type == "MyWorkflow"
      assert description.task_queue == "queue"
      assert description.history_length == 12
      assert DateTime.to_unix(description.start_time) == 1_700_000_000
      assert %WS.DescribeWorkflowExecutionResponse{} = description.raw
    end
  end

  describe "Workflow.list/3 and count/3" do
    test "list decodes each entry's memo and search attributes" do
      reference = connection(fn _ -> {:ok, %{}} end)

      responder = fn _input ->
        {:ok,
         %WS.ListWorkflowExecutionsResponse{
           executions: [
             %WorkflowExecutionInfo{
               execution: %WorkflowExecution{workflow_id: "wf-1", run_id: "run-1"},
               memo: encoded_memo(reference, %{"phase" => "secret"}),
               search_attributes: search_attributes()
             }
           ],
           next_page_token: "page-2"
         }}
      end

      assert {:ok, page} = Workflow.list(Workflow.new(connection(responder)))

      assert [entry] = page.executions
      assert entry.memo == %{"phase" => "secret"}
      assert entry.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert page.next_page_token == "page-2"
      assert %WS.ListWorkflowExecutionsResponse{} = page.raw
    end

    test "count decodes aggregation group values" do
      responder = fn _input ->
        {:ok,
         %WS.CountWorkflowExecutionsResponse{
           count: 7,
           groups: [
             %WS.CountWorkflowExecutionsResponse.AggregationGroup{
               count: 7,
               group_values: [
                 Temporal.Common.DataConverter.encode_one!(
                   Temporal.Common.DataConverter.JSON,
                   "Running"
                 )
               ]
             }
           ]
         }}
      end

      assert {:ok, %{count: 7, groups: [group]}} =
               Workflow.count(Workflow.new(connection(responder)))

      assert group.group_values == ["Running"]
    end
  end

  describe "ScheduleHandle.describe/2" do
    test "returns the Schedule as plain data with a decoded memo" do
      reference = connection(fn _ -> {:ok, %{}} end)

      responder = fn _input ->
        {:ok,
         %WS.DescribeScheduleResponse{
           schedule: %ScheduleApi.Schedule{
             spec: %ScheduleApi.ScheduleSpec{
               timezone_name: "Europe/Lisbon",
               interval: [
                 %ScheduleApi.IntervalSpec{
                   interval: %Google.Protobuf.Duration{seconds: 3_600}
                 }
               ]
             },
             state: %ScheduleApi.ScheduleState{paused: true, notes: "held"}
           },
           memo: encoded_memo(reference, %{"owner" => "billing"}),
           search_attributes: search_attributes(),
           conflict_token: "token-1"
         }}
      end

      handle = ScheduleHandle.new(connection(responder), "sched-1")

      assert {:ok, description} = ScheduleHandle.describe(handle)

      assert description.schedule_id == "sched-1"
      assert description.memo == %{"owner" => "billing"}
      assert description.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert description.conflict_token == "token-1"

      assert description.schedule.spec.timezone == "Europe/Lisbon"
      assert description.schedule.spec.intervals == [%{every: 3_600_000, offset: nil}]
      assert description.schedule.state.paused == true
      assert %WS.DescribeScheduleResponse{} = description.raw
    end
  end

  describe "Schedule.list/2" do
    test "decodes each summary's memo, search attributes, and spec" do
      reference = connection(fn _ -> {:ok, %{}} end)

      responder = fn _input ->
        {:ok,
         %WS.ListSchedulesResponse{
           schedules: [
             %ScheduleApi.ScheduleListEntry{
               schedule_id: "sched-1",
               memo: encoded_memo(reference, %{"owner" => "billing"}),
               search_attributes: search_attributes(),
               info: %ScheduleApi.ScheduleListInfo{
                 spec: %ScheduleApi.ScheduleSpec{timezone_name: "UTC"},
                 workflow_type: %WorkflowType{name: "ReportWorkflow"},
                 notes: "nightly",
                 paused: false
               }
             }
           ],
           next_page_token: <<>>
         }}
      end

      assert {:ok, page} = Schedule.list(Schedule.new(connection(responder)))

      assert [entry] = page.schedules
      assert entry.schedule_id == "sched-1"
      assert entry.memo == %{"owner" => "billing"}
      assert entry.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert entry.workflow_type == "ReportWorkflow"
      assert entry.spec.timezone == "UTC"
    end
  end

  describe "Activity read paths" do
    test "describe decodes search attributes and payload-bearing fields" do
      reference = connection(fn _ -> {:ok, %{}} end)

      responder = fn _input ->
        {:ok,
         %WS.DescribeActivityExecutionResponse{
           run_id: "run-1",
           info: %ActivityApi.ActivityExecutionInfo{
             activity_id: "act-1",
             run_id: "run-1",
             activity_type: %Temporal.Api.Common.V1.ActivityType{name: "Charge"},
             task_queue: "queue",
             attempt: 2,
             heartbeat_details: Connection.encode(reference, [%{progress: 40}]),
             search_attributes: search_attributes()
           },
           input: Connection.encode(reference, [%{amount: 500}])
         }}
      end

      handle = ActivityHandle.new(connection(responder), "act-1", "run-1")

      assert {:ok, description} = ActivityHandle.describe(handle)

      assert description.activity_id == "act-1"
      assert description.activity_type == "Charge"
      assert description.attempt == 2
      assert description.heartbeat_details == %{progress: 40}
      assert description.input == %{amount: 500}
      assert description.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert %WS.DescribeActivityExecutionResponse{} = description.raw
    end

    test "list decodes each entry's search attributes" do
      responder = fn _input ->
        {:ok,
         %WS.ListActivityExecutionsResponse{
           executions: [
             %ActivityApi.ActivityExecutionListInfo{
               activity_id: "act-1",
               search_attributes: search_attributes()
             }
           ],
           next_page_token: <<>>
         }}
      end

      assert {:ok, page} = Activity.list(Activity.new(connection(responder)))
      assert [%{activity_id: "act-1", search_attributes: attributes}] = page.executions
      assert attributes == %{"CustomKeywordField" => "urgent"}
    end
  end

  describe "Nexus read paths" do
    test "describe decodes the input and search attributes" do
      reference = connection(fn _ -> {:ok, %{}} end)

      responder = fn _input ->
        {:ok,
         %WS.DescribeNexusOperationExecutionResponse{
           run_id: "run-1",
           info: %NexusApi.NexusOperationExecutionInfo{
             operation_id: "op-1",
             run_id: "run-1",
             endpoint: "payments",
             service: "billing",
             operation: "charge",
             search_attributes: search_attributes()
           },
           input: Connection.encode_one(reference, %{amount: 500})
         }}
      end

      handle = NexusOperationHandle.new(connection(responder), "op-1", run_id: "run-1")

      assert {:ok, description} = NexusOperationHandle.describe(handle)

      assert description.operation_id == "op-1"
      assert description.endpoint == "payments"
      assert description.input == %{amount: 500}
      assert description.search_attributes == %{"CustomKeywordField" => "urgent"}
      assert %WS.DescribeNexusOperationExecutionResponse{} = description.raw
    end

    test "list and count decode their entries" do
      list_responder = fn _input ->
        {:ok,
         %WS.ListNexusOperationExecutionsResponse{
           operations: [
             %NexusApi.NexusOperationExecutionListInfo{
               operation_id: "op-1",
               search_attributes: search_attributes()
             }
           ],
           next_page_token: <<>>
         }}
      end

      assert {:ok, page} = Nexus.list(Nexus.new(connection(list_responder)))
      assert [%{operation_id: "op-1", search_attributes: attributes}] = page.operations
      assert attributes == %{"CustomKeywordField" => "urgent"}

      count_responder = fn _input ->
        {:ok, %WS.CountNexusOperationExecutionsResponse{count: 3}}
      end

      assert {:ok, %{count: 3, groups: []}} = Nexus.count(Nexus.new(connection(count_responder)))
    end
  end
end
