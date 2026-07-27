defmodule Temporal.Worker.NexusInterceptionTest do
  @moduledoc """
  The Nexus executor previously had no interceptor pipeline at all, which made the OpenTelemetry
  handler-side stages unreachable — declared in the interceptor but never invoked by anything.
  """
  use ExUnit.Case, async: true

  alias Temporal.Api.Nexus.V1, as: NexusApi
  alias Temporal.Worker.Executor.Nexus, as: Executor

  defmodule RecordingInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:stage, operation, input})
      next.(input)
    end
  end

  defmodule TerminalInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, _input, _next, _config), do: {:ok, %{}}
  end

  defmodule Service do
    @moduledoc false
    def execute(_operation, _input, _context), do: {:ok, :done}
    def cancel(_operation, _token, _context), do: :ok
  end

  defp options do
    connection = %Temporal.Client.Connection{
      channel: nil,
      target: "t",
      namespace: "ns",
      identity: "i",
      interceptors: [{RecordingInterceptor, self()}, {TerminalInterceptor, nil}]
    }

    [connection: connection, task_queue: "tq", nexus: %{"svc" => Service}, id: :w]
  end

  defp start_task do
    %{
      task_token: "token",
      request: %NexusApi.Request{
        variant:
          {:start_operation,
           %NexusApi.StartOperationRequest{service: "svc", operation: "op", callback: ""}}
      }
    }
  end

  defp cancel_task do
    %{
      task_token: "token",
      request: %NexusApi.Request{
        variant:
          {:cancel_operation,
           %NexusApi.CancelOperationRequest{
             service: "svc",
             operation: "op",
             operation_token: "tok"
           }}
      }
    }
  end

  test "the handler-side execute stage fires for a real Nexus start task" do
    Executor.execute(start_task(), options())

    assert_received {:stage, :execute_nexus_operation, input}
    assert input.operation == "op"
    assert input.service == "svc"
  end

  test "the handler-side cancel stage fires for a real Nexus cancel task" do
    Executor.execute(cancel_task(), options())

    assert_received {:stage, :cancel_nexus_operation, input}
    assert input.operation == "op"
    assert input.operation_token == "tok"
  end

  test "the handler context reaches the interceptor, so spans can be attributed" do
    Executor.execute(start_task(), options())

    assert_received {:stage, :execute_nexus_operation, input}
    assert input.info.service == "svc"
  end

  test "worker-scoped interceptors compose with connection-scoped ones" do
    worker_options = Keyword.put(options(), :interceptors, [{RecordingInterceptor, self()}])

    Executor.execute(start_task(), worker_options)

    assert_received {:stage, :execute_nexus_operation, _}
    assert_received {:stage, :execute_nexus_operation, _}
  end
end
