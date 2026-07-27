defmodule Temporal.Client.AsyncActivityByIdTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{AsyncActivity, Connection}

  defmodule RpcInterceptor do
    @moduledoc false

    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, :done}
    end
  end

  defp client do
    connection = %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns",
      identity: "client",
      interceptors: [{RpcInterceptor, self()}]
    }

    AsyncActivity.new(connection)
  end

  describe "targeting a Standalone Activity, which has no Workflow" do
    test "complete_by_id omits workflow_id" do
      AsyncActivity.complete_by_id(client(), "activity-1", :result)

      assert_received {:rpc, :respond_activity_task_completed_by_id, request}
      assert request.workflow_id == ""
      assert request.activity_id == "activity-1"
    end

    test "heartbeat_by_id omits workflow_id" do
      AsyncActivity.heartbeat_by_id(client(), "activity-1", [:progress])

      assert_received {:rpc, :record_activity_task_heartbeat_by_id, request}
      assert request.workflow_id == ""
    end

    test "fail_by_id omits workflow_id" do
      AsyncActivity.fail_by_id(client(), "activity-1", "boom")

      assert_received {:rpc, :respond_activity_task_failed_by_id, request}
      assert request.workflow_id == ""
    end

    test "cancel_by_id omits workflow_id" do
      AsyncActivity.cancel_by_id(client(), "activity-1", [:cancelled])

      assert_received {:rpc, :respond_activity_task_canceled_by_id, request}
      assert request.workflow_id == ""
    end
  end

  describe "targeting a Workflow-bound Activity" do
    test "workflow_id and run_id are threaded through" do
      AsyncActivity.complete_by_id(client(), "activity-1", :result,
        workflow_id: "wf-1",
        run_id: "run-1"
      )

      assert_received {:rpc, :respond_activity_task_completed_by_id, request}
      assert request.workflow_id == "wf-1"
      assert request.run_id == "run-1"
    end

    test "run_id defaults to empty, meaning the latest run" do
      AsyncActivity.cancel_by_id(client(), "activity-1", [], workflow_id: "wf-1")

      assert_received {:rpc, :respond_activity_task_canceled_by_id, request}
      assert request.run_id == ""
    end
  end
end
