defmodule Temporal.Client.ConnectionCloseTest do
  @moduledoc "`close/1` is idempotent: closing an already-closed connection must not exit the caller."

  use ExUnit.Case, async: true

  alias Temporal.Client.Connection

  # In a live client GRPC.Stub is always loaded. Without this the disconnect can be skipped
  # entirely, which hides whether close/1 handles the exit.
  setup do
    Code.ensure_loaded!(GRPC.Stub)
    :ok
  end

  defp connection(channel) do
    %Connection{
      channel: channel,
      target: "localhost:7233",
      namespace: "ns-1",
      identity: "client"
    }
  end

  # An unregistered orchestrator: GenServer.call to its global name exits with :noproc, the same
  # state a closed connection is in.
  defp orphaned_channel,
    do: %GRPC.Channel{
      host: "localhost",
      port: 7233,
      scheme: "http",
      ref: make_ref(),
      adapter: GRPC.Client.Adapters.Gun,
      adapter_payload: %{conn_pid: nil}
    }

  test "closing twice does not exit the caller" do
    connection = connection(orphaned_channel())

    assert Connection.close(connection) == :ok
    assert Connection.close(connection) == :ok
  end

  test "a connection that never opened a channel closes cleanly" do
    assert Connection.close(connection(nil)) == :ok
  end
end
