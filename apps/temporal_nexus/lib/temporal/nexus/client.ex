defmodule Temporal.Nexus.Client do
  @moduledoc "Low-level Nexus worker-service RPC access."

  alias Temporal.Client.{Connection, Service}

  def rpc(%Connection{} = connection, stub, name, request, options \\ []) do
    Service.rpc(connection, stub, name, request, options)
  end
end
