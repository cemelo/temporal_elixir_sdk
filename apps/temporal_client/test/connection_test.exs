defmodule Temporal.Client.ConnectionTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection

  defmodule RpcInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, Connection.call_options(input.connection, input.options)})

      {:ok,
       %WS.GetSystemInfoResponse{
         server_version: "1.31.2",
         capabilities: %WS.GetSystemInfoResponse.Capabilities{eager_workflow_start: true}
       }}
    end
  end

  test "call options merge namespace, authorization, metadata, and timeout" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "test",
      api_key: "secret",
      metadata: %{"base" => "value", "override" => "base"},
      rpc_timeout: 500
    }

    options =
      Connection.call_options(connection,
        namespace: "other",
        timeout: 100,
        metadata: %{"override" => "request"}
      )

    assert options[:timeout] == 100
    assert options[:metadata]["temporal-namespace"] == "other"
    assert options[:metadata]["authorization"] == "Bearer secret"
    assert options[:metadata]["base"] == "value"
    assert options[:metadata]["override"] == "request"

    bearer = %{connection | api_key: "Bearer existing"} |> Connection.call_options()
    assert bearer[:metadata]["authorization"] == "Bearer existing"

    unauthenticated = %{connection | api_key: ""} |> Connection.call_options()
    refute Map.has_key?(unauthenticated[:metadata], "authorization")
  end

  test "single-value conversion and nil decoding use the configured codec chain" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "test",
      payload_codecs: [Temporal.Common.PayloadCodec.Zlib]
    }

    payload = Connection.encode_one(connection, %{answer: 42})
    assert payload.metadata["encoding"] == "binary/zlib"
    assert Connection.decode_one(connection, payload) == %{answer: 42}
    assert Connection.decode(connection, nil) == []
  end

  test "connection conversion applies a codec chain" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "test",
      payload_codecs: [Temporal.Common.PayloadCodec.Zlib]
    }

    assert connection.data_converter == Temporal.Common.DataConverter.ErlangTerm

    value = {:ok, %{answer: 42}}
    payloads = Connection.encode(connection, [value])
    assert hd(payloads.payloads).metadata["encoding"] == "binary/zlib"
    assert Connection.decode(connection, payloads) == [value]
  end

  describe "client identity metadata" do
    test "every call reports client-name and client-version" do
      {name, version} = Connection.client_identity()
      metadata = connection() |> Connection.call_options() |> Keyword.fetch!(:metadata)

      assert metadata["client-name"] == name
      assert name == "temporal-elixir"
      assert metadata["client-version"] == version
      assert version =~ ~r/^\d+\.\d+\.\d+/
    end

    test "a caller who set them keeps them" do
      metadata =
        connection(metadata: %{"client-name" => "mine", "client-version" => "9.9.9"})
        |> Connection.call_options()
        |> Keyword.fetch!(:metadata)

      assert metadata["client-name"] == "mine"
      assert metadata["client-version"] == "9.9.9"
    end
  end

  describe ":api_key and a caller-supplied authorization" do
    test "an authorization header set on the connection is not clobbered by the key" do
      metadata =
        connection(api_key: "configured", metadata: %{"authorization" => "Bearer supplied"})
        |> Connection.call_options()
        |> Keyword.fetch!(:metadata)

      assert metadata["authorization"] == "Bearer supplied"
    end

    test "the key still fills the header in when nothing more specific has" do
      metadata =
        connection(api_key: "configured")
        |> Connection.call_options()
        |> Keyword.fetch!(:metadata)

      assert metadata["authorization"] == "Bearer configured"
    end
  end

  describe "with_deadline/3" do
    test "clamps the timeout of every call in the scope" do
      connection = connection(rpc_timeout: 60_000)

      Connection.with_deadline(connection, {1, :second}, fn scoped ->
        assert Keyword.fetch!(Connection.call_options(scoped), :timeout) <= 1_000
      end)

      assert Keyword.fetch!(Connection.call_options(connection), :timeout) == 60_000
    end

    test "is a ceiling, so a shorter per-call timeout still wins" do
      Connection.with_deadline(connection(), {30, :second}, fn scoped ->
        assert Keyword.fetch!(Connection.call_options(scoped, timeout: 50), :timeout) == 50
      end)
    end

    test "nesting narrows and never widens" do
      Connection.with_deadline(connection(), {1, :second}, fn outer ->
        Connection.with_deadline(outer, {60, :second}, fn inner ->
          assert Keyword.fetch!(Connection.call_options(inner), :timeout) <= 1_000
        end)
      end)
    end
  end

  describe "with_metadata/3" do
    test "layers headers over the connection's own for the scope only" do
      connection = connection(metadata: %{"base" => "value"})

      Connection.with_metadata(connection, %{"authorization" => "Bearer scoped"}, fn scoped ->
        metadata = scoped |> Connection.call_options() |> Keyword.fetch!(:metadata)
        assert metadata["authorization"] == "Bearer scoped"
        assert metadata["base"] == "value"
      end)

      metadata = connection |> Connection.call_options() |> Keyword.fetch!(:metadata)
      refute Map.has_key?(metadata, "authorization")
    end
  end

  describe "for_namespace/2" do
    test "a per-call override moves the codec context with the request" do
      connection = connection()

      assert Connection.for_namespace(connection, []) == connection
      assert Connection.for_namespace(connection, namespace: "default") == connection
      assert Connection.for_namespace(connection, namespace: "other").namespace == "other"
    end
  end

  describe "system_info/2" do
    test "reads the server version and capabilities" do
      connection = connection(interceptors: [{RpcInterceptor, self()}])

      assert {:ok,
              %WS.GetSystemInfoResponse{server_version: "1.31.2", capabilities: capabilities}} =
               Connection.system_info(connection)

      assert capabilities.eager_workflow_start
      assert_receive {:rpc, :get_system_info, _options}
    end
  end

  defp connection(options \\ []) do
    struct!(
      %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "test"
      },
      options
    )
  end
end
