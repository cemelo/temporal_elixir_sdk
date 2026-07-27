defmodule Temporal.Client.HealthTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Client.Health.{HealthCheckRequest, HealthCheckResponse}

  defmodule RpcInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.service, input.rpc, input.request})
      responder.(input)
    end
  end

  defp client(responder) do
    %Temporal.Client{
      connection: %Connection{
        channel: nil,
        target: "test",
        namespace: "ns",
        identity: "client",
        interceptors: [{RpcInterceptor, {self(), responder}}]
      }
    }
  end

  test "reports the server's serving status through the standard gRPC health service" do
    responder = fn _ -> {:ok, %HealthCheckResponse{status: :SERVING}} end

    assert {:ok, :serving} = Temporal.Client.health(client(responder))

    assert_receive {:rpc, Temporal.Client.Health.Stub, :check, %HealthCheckRequest{service: ""}}
  end

  test "names a specific service when asked" do
    responder = fn _ -> {:ok, %HealthCheckResponse{status: :NOT_SERVING}} end

    assert {:ok, :not_serving} =
             Temporal.Client.health(client(responder),
               service: "temporal.api.workflowservice.v1.WorkflowService"
             )

    assert_receive {:rpc, _stub, :check, %HealthCheckRequest{service: "temporal" <> _}}
  end

  test "an unset status reads as unknown rather than crashing a probe" do
    responder = fn _ -> {:ok, %HealthCheckResponse{}} end
    assert {:ok, :unknown} = Temporal.Client.health(client(responder))
  end

  test "a transport failure is mapped like every other client's" do
    responder = fn _ -> {:error, %GRPC.RPCError{status: 14, message: "unavailable"}} end

    assert {:error, %Temporal.Client.Error.ServiceError{status: 14}} =
             Temporal.Client.health(client(responder))
  end

  test "the request and response round-trip through the wire format" do
    request = %HealthCheckRequest{service: "svc"}
    assert HealthCheckRequest.decode(Protobuf.encode(request)) == request

    response = %HealthCheckResponse{status: :SERVING}
    assert HealthCheckResponse.decode(Protobuf.encode(response)) == response
  end
end
