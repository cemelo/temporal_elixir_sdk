defmodule Temporal.Testing.TimeSkippingClientTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.History.V1
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, WorkflowHandle}
  alias Temporal.Testing.{TestWorkflowEnvironment, TimeSkippingWorkflowClient}

  defmodule RpcInterceptor do
    def intercept(:client_rpc, %{rpc: :get_workflow_execution_history} = input, _next, owner) do
      send(owner, {:rpc, input.rpc})

      attributes = %V1.WorkflowExecutionCompletedEventAttributes{
        result:
          Temporal.Common.DataConverter.encode(
            Temporal.Common.DataConverter.Default,
            ["done"]
          )
      }

      event = %V1.HistoryEvent{
        event_id: 5,
        attributes: {:workflow_execution_completed_event_attributes, attributes}
      }

      {:ok, %WS.GetWorkflowExecutionHistoryResponse{history: %History{events: [event]}}}
    end

    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc})
      {:ok, %{operation: input.rpc}}
    end
  end

  defp environment(mode) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, self()}]
    }

    %TestWorkflowEnvironment{
      mode: mode,
      target: "test",
      client: %Temporal.Client{connection: connection}
    }
  end

  defp handle(environment) do
    WorkflowHandle.new(environment.client.connection,
      workflow_id: "workflow-id",
      run_id: "run-id",
      result_run_id: "run-id"
    )
  end

  test "supports_time_skipping?/1 answers without matching on the struct" do
    assert TestWorkflowEnvironment.supports_time_skipping?(environment(:time_skipping))
    refute TestWorkflowEnvironment.supports_time_skipping?(environment(:local))
    refute TestWorkflowEnvironment.supports_time_skipping?(environment(:existing))
  end

  test "the environment's Workflow client unlocks time skipping around a result wait" do
    environment = environment(:time_skipping)
    client = TestWorkflowEnvironment.workflow(environment)

    assert {:ok, "done"} =
             TimeSkippingWorkflowClient.result(client, handle(environment), timeout: 1_000)

    assert_receive {:rpc, :unlock_time_skipping}
    assert_receive {:rpc, :get_workflow_execution_history}
    assert_receive {:rpc, :lock_time_skipping}
  end

  test "the lock is restored even when the wait raises" do
    environment = environment(:time_skipping)

    assert_raise RuntimeError, "boom", fn ->
      TestWorkflowEnvironment.with_time_skipping(environment, fn -> raise "boom" end)
    end

    assert_receive {:rpc, :unlock_time_skipping}
    assert_receive {:rpc, :lock_time_skipping}
  end

  test "a non-time-skipping environment waits without touching the test service" do
    environment = environment(:existing)
    client = TestWorkflowEnvironment.workflow(environment)

    assert {:ok, "done"} =
             TimeSkippingWorkflowClient.result(client, handle(environment), timeout: 1_000)

    assert_receive {:rpc, :get_workflow_execution_history}
    refute_receive {:rpc, :unlock_time_skipping}
    refute_receive {:rpc, :lock_time_skipping}
  end

  test "sleep answers :ok in both modes" do
    assert :ok = TestWorkflowEnvironment.sleep(environment(:time_skipping), 1)
    assert_receive {:rpc, :unlock_time_skipping_with_sleep}

    assert :ok = TestWorkflowEnvironment.sleep(environment(:existing), 1)
    refute_receive {:rpc, :unlock_time_skipping_with_sleep}
  end
end
