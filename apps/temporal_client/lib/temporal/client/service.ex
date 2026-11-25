defmodule Temporal.Client.Service do
  @moduledoc """
  Low-level access to every generated Temporal service RPC.

  High-level clients use this module, and unsupported/new server operations remain immediately
  available by passing their generated request struct and snake-cased RPC name.
  """

  alias Temporal.Client.{Connection, Metrics}
  alias Temporal.Common.Retry
  alias Temporal.Common.{Interceptor, Telemetry}

  @stubs %{
    workflow: Temporal.Api.Workflowservice.V1.WorkflowService.Stub,
    operator: Temporal.Api.Operatorservice.V1.OperatorService.Stub
  }

  @spec rpc(Connection.t(), atom() | module(), atom(), struct(), keyword()) ::
          {:ok, struct()} | {:error, term()}
  def rpc(connection, service, rpc_name, request, options \\ []) do
    stub = Map.get(@stubs, service, service)

    input = %{
      connection: connection,
      service: service,
      rpc: rpc_name,
      request: request,
      options: options
    }

    Interceptor.call(connection.interceptors, :client_rpc, input, fn input ->
      namespace = Keyword.get(input.options, :namespace, input.connection.namespace)

      metadata = %{
        service: input.service,
        rpc: input.rpc,
        temporal_namespace: namespace
      }

      Telemetry.span([:client, :rpc], metadata, fn ->
        Retry.run(Retry.config(connection.retry), input.rpc, input.request, fn ->
          Metrics.attempt(namespace, input.rpc, input.request, fn ->
            dispatch(stub, input)
          end)
        end)
      end)
    end)
  end

  defp dispatch(stub, %{connection: connection, rpc: rpc, request: request, options: options}) do
    Code.ensure_loaded!(stub)
    # Names the resource the call acts on, so a proxy can route it without reading the body.
    options = Temporal.Client.ResourceHeader.put(options, rpc, request)

    cond do
      function_exported?(stub, rpc, 3) ->
        apply(stub, rpc, [
          connection.channel,
          request,
          Connection.call_options(connection, options)
        ])

      function_exported?(stub, rpc, 2) ->
        apply(stub, rpc, [connection.channel, request])

      true ->
        {:error, {:unknown_rpc, stub, rpc}}
    end
  end
end
