defmodule Temporal.Client.ServiceRetryTest do
  use ExUnit.Case, async: false

  alias Temporal.Client.{Connection, Service}

  defmodule FlakyStub do
    @moduledoc false

    def start_workflow_execution(_channel, request, _options) do
      send(Process.get(:owner), {:request, request})

      case Agent.get_and_update(Process.get(:failures), &{&1, max(&1 - 1, 0)}) do
        0 -> {:ok, :started}
        _ -> {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}
      end
    end
  end

  setup do
    {:ok, agent} = Agent.start_link(fn -> 0 end)
    Process.put(:owner, self())
    Process.put(:failures, agent)
    :ok
  end

  defp connection(retry) do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns",
      identity: "test",
      retry: Temporal.Common.Retry.config(retry)
    }
  end

  defp request, do: %{request_id: "stable-request-id", workflow_id: "wf-1"}

  test "a transient failure is retried and the call succeeds" do
    Agent.update(Process.get(:failures), fn _ -> 2 end)

    assert {:ok, :started} =
             Service.rpc(
               connection(initial_interval_ms: 1, max_interval_ms: 2),
               FlakyStub,
               :start_workflow_execution,
               request()
             )

    assert_received {:request, _}
    assert_received {:request, _}
    assert_received {:request, _}
    refute_received {:request, _}
  end

  test "every attempt reuses the same request_id, so the server deduplicates" do
    Agent.update(Process.get(:failures), fn _ -> 2 end)

    Service.rpc(
      connection(initial_interval_ms: 1, max_interval_ms: 2),
      FlakyStub,
      :start_workflow_execution,
      request()
    )

    ids =
      for _ <- 1..3 do
        assert_received {:request, request}
        request.request_id
      end

    assert ids == ["stable-request-id", "stable-request-id", "stable-request-id"]
  end

  test "retry: false restores single-shot behaviour" do
    Agent.update(Process.get(:failures), fn _ -> 2 end)

    assert {:error, %GRPC.RPCError{status: 14}} =
             Service.rpc(connection(false), FlakyStub, :start_workflow_execution, request())

    assert_received {:request, _}
    refute_received {:request, _}
  end

  test "one logical call emits exactly one [:client, :rpc] span despite retries" do
    Agent.update(Process.get(:failures), fn _ -> 2 end)
    owner = self()

    :telemetry.attach_many(
      "service-retry-span",
      [[:temporal, :client, :rpc, :start], [:temporal, :client, :rpc, :stop]],
      fn event, _measurements, _metadata, _config -> send(owner, {:span, event}) end,
      nil
    )

    on_exit(fn -> :telemetry.detach("service-retry-span") end)

    Service.rpc(
      connection(initial_interval_ms: 1, max_interval_ms: 2),
      FlakyStub,
      :start_workflow_execution,
      request()
    )

    assert_received {:span, [:temporal, :client, :rpc, :start]}
    assert_received {:span, [:temporal, :client, :rpc, :stop]}
    refute_received {:span, [:temporal, :client, :rpc, :start]}
  end

  test "retry is on by default for a connection built without the option" do
    Agent.update(Process.get(:failures), fn _ -> 1 end)

    assert {:ok, :started} =
             Service.rpc(connection(nil), FlakyStub, :start_workflow_execution, request())

    assert_received {:request, _}
    assert_received {:request, _}
  end
end
