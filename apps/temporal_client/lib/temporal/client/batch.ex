defmodule Temporal.Client.Batch do
  @moduledoc "Starts, stops, describes, and lists Temporal batch operations."

  alias Temporal.Client.{Connection, Error, Service}

  @enforce_keys [:connection]
  defstruct [:connection]

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  def start(client, request, options \\ []),
    do: rpc(client, :start_batch_operation, request, options)

  def stop(client, request, options \\ []),
    do: rpc(client, :stop_batch_operation, request, options)

  def describe(client, request, options \\ []),
    do: rpc(client, :describe_batch_operation, request, options)

  def list(client, request, options \\ []),
    do: rpc(client, :list_batch_operations, request, options)

  defp rpc(client, name, request, options) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :batch)
  end
end
