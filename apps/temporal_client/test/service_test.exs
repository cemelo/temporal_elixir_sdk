defmodule Temporal.Client.ServiceTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{Connection, Service}

  defmodule ThreeArityStub do
    def call(channel, request, options), do: {:ok, {channel, request, options}}
  end

  defmodule TwoArityStub do
    def call(channel, request), do: {:ok, {channel, request}}
  end

  test "invokes generated-style three-arity stubs with connection call options" do
    connection = connection()
    request = %{value: 42}

    assert {:ok, {:channel, ^request, options}} =
             Service.rpc(connection, ThreeArityStub, :call, request,
               namespace: "other",
               timeout: 123
             )

    assert options[:timeout] == 123
    assert options[:metadata]["temporal-namespace"] == "other"
  end

  test "invokes two-arity stubs and reports unknown RPCs" do
    connection = connection()
    request = %{value: 42}

    assert {:ok, {:channel, ^request}} = Service.rpc(connection, TwoArityStub, :call, request)

    assert {:error, {:unknown_rpc, TwoArityStub, :missing}} =
             Service.rpc(connection, TwoArityStub, :missing, request)
  end

  defp connection do
    %Connection{
      channel: :channel,
      target: "test",
      namespace: "default",
      identity: "client"
    }
  end
end
