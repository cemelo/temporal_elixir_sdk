defmodule Temporal.Client.RequestMetricsTest do
  use ExUnit.Case, async: false

  alias Temporal.Client.{Connection, Metrics, Service}

  @request_event [:temporal, :client, :request]

  defmodule FlakyStub do
    @moduledoc false

    def start_workflow_execution(_channel, _request, _options) do
      case Agent.get_and_update(Process.get(:failures), &{&1, max(&1 - 1, 0)}) do
        0 -> {:ok, :started}
        _remaining -> {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}
      end
    end

    def poll_workflow_task_queue(_channel, _request, _options), do: {:ok, %{task_token: <<>>}}
  end

  setup do
    {:ok, agent} = Agent.start_link(fn -> 0 end)
    Process.put(:failures, agent)
    :ok
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "metrics-ns",
      identity: "test",
      retry: Temporal.Common.Retry.config(initial_interval_ms: 1, max_interval_ms: 2)
    }
  end

  defp attach(name) do
    :telemetry_test.attach_event_handlers(self(), [name])
    on_exit(fn -> :telemetry.detach({:telemetry_test, [name], self()}) end)
  end

  describe "operation names" do
    test "the tag is the PascalCase gRPC method, which is what dashboards filter on" do
      assert Metrics.operation(:poll_workflow_task_queue) == "PollWorkflowTaskQueue"
      assert Metrics.operation(:start_workflow_execution) == "StartWorkflowExecution"
      assert Metrics.operation(:describe_namespace) == "DescribeNamespace"

      assert Metrics.operation(:respond_activity_task_completed_by_id) ==
               "RespondActivityTaskCompletedById"
    end

    test "the mapping is precomputed from the generated service definitions" do
      operations = Metrics.operations()

      assert map_size(operations) > 50
      assert operations[:signal_workflow_execution] == "SignalWorkflowExecution"
      assert operations[:add_search_attributes] == "AddSearchAttributes"
    end
  end

  describe "long-poll classification" do
    test "the four polls plus a waiting history read are long" do
      assert Metrics.long_poll?(:poll_workflow_task_queue, %{})
      assert Metrics.long_poll?(:poll_activity_task_queue, %{})
      assert Metrics.long_poll?(:poll_nexus_task_queue, %{})
      assert Metrics.long_poll?(:poll_workflow_execution_update, %{})
      assert Metrics.long_poll?(:get_workflow_execution_history, %{wait_new_event: true})
    end

    test "an ordinary history read is not" do
      refute Metrics.long_poll?(:get_workflow_execution_history, %{wait_new_event: false})
      refute Metrics.long_poll?(:start_workflow_execution, %{})
    end
  end

  describe "emission" do
    test "an RPC that needed one retry emits two request events, not one" do
      attach(@request_event)
      Agent.update(Process.get(:failures), fn _ -> 1 end)

      assert {:ok, :started} =
               Service.rpc(connection(), FlakyStub, :start_workflow_execution, %{})

      assert_received {@request_event, _ref, %{count: 1, duration: _},
                       %{status: :error, failure_reason: :unavailable} = first}

      assert_received {@request_event, _ref, %{count: 1}, %{status: :ok} = second}
      refute_received {@request_event, _ref, _measurements, _metadata}

      assert first.operation == "StartWorkflowExecution"
      assert first.namespace == "metrics-ns"
      assert first.long_poll? == false
      assert second.operation == "StartWorkflowExecution"
    end

    test "a long poll is flagged so it lands in the long_request family" do
      attach(@request_event)

      Service.rpc(connection(), FlakyStub, :poll_workflow_task_queue, %{})

      assert_received {@request_event, _ref, _measurements, %{long_poll?: true} = metadata}
      assert metadata.operation == "PollWorkflowTaskQueue"
    end

    test "the namespace option overrides the connection's" do
      attach(@request_event)

      Service.rpc(connection(), FlakyStub, :start_workflow_execution, %{}, namespace: "other-ns")

      assert_received {@request_event, _ref, _measurements, %{namespace: "other-ns"}}
    end

    test "the request metadata carries no unbounded identifier" do
      attach(@request_event)

      Service.rpc(connection(), FlakyStub, :start_workflow_execution, %{})

      assert_received {@request_event, _ref, _measurements, metadata}

      for key <- [:workflow_id, :run_id, :activity_id, :attempt, :task_token] do
        refute Map.has_key?(metadata, key)
      end
    end
  end
end
