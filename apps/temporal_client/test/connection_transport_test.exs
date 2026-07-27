defmodule Temporal.Client.ConnectionTransportTest do
  @moduledoc """
  Connection transport parity: TLS and mTLS, keepalive, proxy, and credential rotation.

  `GRPC.Stub.connect/2` is not called here — these assert the options the SDK derives, which is
  where the parity gaps were. Establishing a real TLS session belongs to an integration test.
  """

  use ExUnit.Case, async: true

  alias Temporal.Client.Connection

  setup_all do
    dir = Path.join(System.tmp_dir!(), "temporal-conn-test-#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    key_path = Path.join(dir, "client.key")
    cert_path = Path.join(dir, "client.crt")

    {_, 0} =
      System.cmd(
        "openssl",
        [
          "req",
          "-x509",
          "-newkey",
          "rsa:2048",
          "-keyout",
          key_path,
          "-out",
          cert_path,
          "-days",
          "1",
          "-nodes",
          "-subj",
          "/CN=temporal-test"
        ],
        stderr_to_stdout: true
      )

    on_exit(fn -> File.rm_rf(dir) end)

    %{key_pem: File.read!(key_path), cert_pem: File.read!(cert_path), dir: dir}
  end

  defp ssl_options(options) do
    options
    |> connect_options()
    |> Keyword.fetch!(:cred)
    |> Map.fetch!(:ssl)
  end

  defp connect_options(options) do
    Connection.connect_options(Keyword.get(options, :target, "localhost:7233"), options)
  end

  describe "TLS" do
    test "is off by default for a plaintext target" do
      refute Keyword.has_key?(connect_options(target: "localhost:7233"), :cred)
    end

    test "is on by default for an https target and for Temporal Cloud hostnames" do
      assert Keyword.has_key?(connect_options(target: "https://example.test:7233"), :cred)
      assert Keyword.has_key?(connect_options(target: "ns.acct.tmprl.cloud:7233"), :cred)
    end

    test "verifies the peer against the bundled CA store by default" do
      ssl = ssl_options(target: "https://example.test:7233")
      assert ssl[:verify] == :verify_peer
      assert is_binary(ssl[:cacertfile]) or is_list(ssl[:cacertfile])
    end

    test "can be disabled explicitly for an https target" do
      refute Keyword.has_key?(
               connect_options(target: "https://example.test:7233", tls: false),
               :cred
             )
    end
  end

  describe "mTLS" do
    test "accepts PEM client material inline", context do
      ssl =
        ssl_options(
          target: "https://example.test",
          tls: [
            client_cert: context.cert_pem,
            client_key: context.key_pem
          ]
        )

      assert is_binary(ssl[:cert])
      assert {_type, der} = ssl[:key]
      assert is_binary(der)
      assert ssl[:verify] == :verify_peer
    end

    test "accepts client material as file paths", context do
      ssl =
        ssl_options(
          target: "https://example.test",
          tls: [
            client_cert_file: Path.join(context.dir, "client.crt"),
            client_key_file: Path.join(context.dir, "client.key")
          ]
        )

      assert ssl[:certfile] =~ "client.crt"
      assert ssl[:keyfile] =~ "client.key"
    end

    test "pins a server CA, inline or by path", context do
      inline =
        ssl_options(target: "https://example.test", tls: [server_root_ca_cert: context.cert_pem])

      assert [der] = inline[:cacerts]
      assert is_binary(der)
      refute Keyword.has_key?(inline, :cacertfile)

      by_path =
        ssl_options(
          target: "https://example.test",
          tls: [server_root_ca_cert_file: Path.join(context.dir, "client.crt")]
        )

      assert by_path[:cacertfile] =~ "client.crt"
    end

    test "overrides the SNI server name" do
      ssl =
        ssl_options(
          target: "https://10.0.0.1:7233",
          tls: [server_name_override: "temporal.internal"]
        )

      assert ssl[:server_name_indication] == ~c"temporal.internal"
    end

    test "passes raw ssl options through and keeps verification on" do
      ssl = ssl_options(target: "https://example.test", tls: [depth: 3])
      assert ssl[:depth] == 3
      assert ssl[:verify] == :verify_peer
    end

    test "an explicit verify setting wins over the default" do
      ssl = ssl_options(target: "https://example.test", tls: [verify: :verify_none])
      assert ssl[:verify] == :verify_none
    end

    test "rejects material that is not PEM" do
      assert_raise ArgumentError, ~r/expected a PEM-encoded certificate/, fn ->
        ssl_options(target: "https://example.test", tls: [client_cert: "not-a-pem"])
      end
    end
  end

  describe "keepalive" do
    test "is on by default, because a long poll sits idle for seventy seconds" do
      assert %{keepalive: 30_000} =
               [] |> connect_options() |> Keyword.fetch!(:adapter_opts) |> http2_opts()
    end

    test "can be turned off explicitly" do
      adapter = Keyword.fetch!(connect_options(keepalive: false), :adapter_opts)
      refute Keyword.has_key?(adapter, :http2_opts)
    end

    test "sets the ping interval and the unacknowledged-ping tolerance" do
      assert %{keepalive: 10_000, keepalive_tolerance: 2} =
               [keepalive: 10_000, keepalive_tolerance: 2]
               |> connect_options()
               |> Keyword.fetch!(:adapter_opts)
               |> http2_opts()
    end

    test "never forwards keepalive_timeout, which gun rejects" do
      opts =
        [keepalive: 30_000, keepalive_timeout: 5_000]
        |> connect_options()
        |> Keyword.fetch!(:adapter_opts)
        |> http2_opts()

      refute Map.has_key?(opts, :keepalive_timeout)
      assert :ok = :gun_http2.check_options(opts)
    end

    test "the default options gun is handed are ones gun accepts" do
      assert :ok =
               []
               |> connect_options()
               |> Keyword.fetch!(:adapter_opts)
               |> http2_opts()
               |> :gun_http2.check_options()
    end

    test "keeps other adapter options the caller supplied" do
      adapter =
        [keepalive: 30_000, adapter_opts: [http2_opts: %{settings_timeout: :infinity}]]
        |> connect_options()
        |> Keyword.fetch!(:adapter_opts)

      assert %{keepalive: 30_000, settings_timeout: :infinity} =
               Keyword.fetch!(adapter, :http2_opts)
    end
  end

  describe "proxy" do
    test "parses a host:port string" do
      adapter =
        [proxy: "proxy.internal:3128"] |> connect_options() |> Keyword.fetch!(:adapter_opts)

      assert Keyword.fetch!(adapter, :proxy) == {~c"proxy.internal", 3128}
    end

    test "accepts an explicit tuple and defaults the port" do
      adapter =
        [proxy: {"proxy.internal", 8080}] |> connect_options() |> Keyword.fetch!(:adapter_opts)

      assert Keyword.fetch!(adapter, :proxy) == {~c"proxy.internal", 8080}

      adapter = [proxy: "proxy.internal"] |> connect_options() |> Keyword.fetch!(:adapter_opts)
      assert Keyword.fetch!(adapter, :proxy) == {~c"proxy.internal", 80}
    end
  end

  describe "message limits" do
    test "are never forwarded, because the gRPC library supports none" do
      options =
        connect_options(
          max_receive_message_length: 32_000_000,
          max_send_message_length: 8_000_000
        )

      refute Keyword.has_key?(options, :max_receive_message_length)
      refute Keyword.has_key?(options, :max_send_message_length)
    end
  end

  describe "credential rotation" do
    test "a string key authorizes every call the same way" do
      connection = connection(api_key: "static-key")
      assert authorization(connection) == "Bearer static-key"
      assert authorization(connection) == "Bearer static-key"
    end

    test "a function key is resolved per call, so rotation takes effect without reconnecting" do
      {:ok, agent} = Agent.start_link(fn -> 1 end)

      connection =
        connection(
          api_key: fn ->
            Agent.get_and_update(agent, fn n -> {"key-#{n}", n + 1} end)
          end
        )

      assert authorization(connection) == "Bearer key-1"
      assert authorization(connection) == "Bearer key-2"
    end

    test "an already-prefixed key is not double-prefixed" do
      assert authorization(connection(api_key: "Bearer supplied")) == "Bearer supplied"
      assert authorization(connection(api_key: fn -> "Bearer rotated" end)) == "Bearer rotated"
    end

    test "no key means no authorization header" do
      refute Map.has_key?(metadata(connection(api_key: nil)), "authorization")
      refute Map.has_key?(metadata(connection(api_key: fn -> "" end)), "authorization")
    end

    test "rejects a key that is neither a string nor a zero-arity function" do
      assert_raise ArgumentError, ~r/:api_key must be a string or a zero-arity function/, fn ->
        Connection.connect(api_key: 123, target: "localhost:1")
      end
    end
  end

  defp connection(options) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      api_key: Keyword.get(options, :api_key)
    }
  end

  defp http2_opts(adapter_opts), do: Keyword.fetch!(adapter_opts, :http2_opts)

  defp metadata(connection),
    do: connection |> Connection.call_options() |> Keyword.fetch!(:metadata)

  defp authorization(connection), do: connection |> metadata() |> Map.get("authorization")
end
