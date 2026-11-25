defmodule Temporal.Client.TimeSkippingTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{
    FastForwardConfig,
    TimeSkippingConfig,
    TimeSkippingFastForwardInfo
  }

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, ScheduleHandle, TimeSkipping, WorkflowHandle}

  defmodule Scripted do
    @moduledoc false
    # Replies with the next response from a list held by an Agent, and reports each request.
    def intercept(:client_rpc, input, _next, {owner, agent}) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, Agent.get_and_update(agent, fn [next | rest] -> {next, rest} end)}
    end
  end

  defp connection(responses) do
    {:ok, agent} = Agent.start_link(fn -> responses end)

    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-identity",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Scripted, {self(), agent}}]
    }
  end

  describe "config/1" do
    test "nil and a built config pass through" do
      assert TimeSkipping.config(nil) == nil
      config = %TimeSkippingConfig{enabled: true}
      assert TimeSkipping.config(config) == config
    end

    test "builds the proto from keyword options" do
      assert %TimeSkippingConfig{
               enabled: true,
               disable_propagation: true,
               max_session_skip_count: 3,
               fast_forward_config: %FastForwardConfig{
                 id: "ff-1",
                 duration: %Google.Protobuf.Duration{seconds: 3600}
               }
             } =
               TimeSkipping.config(
                 enabled: true,
                 disable_propagation: true,
                 max_session_skip_count: 3,
                 fast_forward: [id: "ff-1", duration: {1, :hour}]
               )
    end

    test "names an unknown option instead of dropping it" do
      assert_raise ArgumentError, ~r/unknown time-skipping option/, fn ->
        TimeSkipping.config(enable: true)
      end
    end
  end

  describe "WorkflowHandle.poll_time_skipping/3" do
    test "re-polls past a poll timeout and returns the completed fast-forward" do
      info = %TimeSkippingFastForwardInfo{fast_forward_id: "ff-1", has_completed: true}

      connection =
        connection([
          %WS.PollWorkflowExecutionTimeSkippingResponse{
            fast_forward_polling_result: :FAST_FORWARD_POLLING_RESULT_POLL_TIMEOUT
          },
          %WS.PollWorkflowExecutionTimeSkippingResponse{
            fast_forward_polling_result: :FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED,
            fast_forward_info: info
          }
        ])

      handle = WorkflowHandle.new(connection, workflow_id: "wf-1", run_id: "run-1")

      assert {:ok, ^info} = WorkflowHandle.poll_time_skipping(handle, "ff-1")

      assert_received {:rpc, :poll_workflow_execution_time_skipping, request}
      assert request.fast_forward_id == "ff-1"
      assert request.workflow_execution.workflow_id == "wf-1"
      assert request.workflow_execution.run_id == "run-1"
      assert_received {:rpc, :poll_workflow_execution_time_skipping, _second}
    end

    test "reports a failed fast-forward with the server's reason" do
      connection =
        connection([
          %WS.PollWorkflowExecutionTimeSkippingResponse{
            fast_forward_polling_result: :FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED,
            failed_reason: "workflow closed"
          }
        ])

      handle = WorkflowHandle.new(connection, workflow_id: "wf-1")

      assert {:error, {:fast_forward_failed, "workflow closed"}} =
               WorkflowHandle.poll_time_skipping(handle, "ff-1")
    end

    test "a deadline stops the poll loop" do
      handle = WorkflowHandle.new(connection([]), workflow_id: "wf-1")
      assert {:error, :timeout} = WorkflowHandle.poll_time_skipping(handle, "ff-1", deadline: 0)
    end
  end

  test "ScheduleHandle.set_time_skipping/3 patches the Schedule with the built config" do
    connection = connection([%WS.PatchScheduleResponse{}])
    handle = ScheduleHandle.new(connection, "schedule-1")

    assert {:ok, _} = ScheduleHandle.set_time_skipping(handle, enabled: true)

    assert_received {:rpc, :patch_schedule, request}
    assert request.schedule_id == "schedule-1"
    assert %TimeSkippingConfig{enabled: true} = request.patch.time_skipping_config
  end
end
