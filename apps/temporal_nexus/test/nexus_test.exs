defmodule Temporal.NexusTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Nexus.Client

  defmodule Handler do
    use Temporal.Nexus, service: "billing"
    def execute(_operation, input, _context), do: {:ok, input}
  end

  defmodule CaptureInterceptor do
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.service, input.rpc, input.request})
      {:ok, :response}
    end
  end

  test "Nexus handler macro exposes its registered service" do
    assert Handler.__temporal_nexus_service__() == "billing"
    assert {:ok, 42} = Handler.execute("operation", 42, %Temporal.Nexus.Context{})
  end

  test "low-level Nexus client routes generated service RPCs" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client",
      interceptors: [{CaptureInterceptor, self()}]
    }

    request = %{operation: "charge"}
    stub = Temporal.Api.Workflowservice.V1.WorkflowService.Stub

    assert {:ok, :response} = Client.rpc(connection, stub, :poll_nexus_task_queue, request)
    assert_receive {:rpc, ^stub, :poll_nexus_task_queue, ^request}
  end
end
