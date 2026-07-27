defmodule Temporal.Cloud.ClientTest do
  use ExUnit.Case, async: true

  alias Temporal.Cloud.Client

  defmodule Stub do
    def call(channel, request, options) do
      send(request.owner, {:cloud_rpc, channel, request, options})
      {:ok, :response}
    end
  end

  test "generic Cloud RPC adds authentication, metadata, and timeout" do
    client = %Client{
      channel: :channel,
      api_key: "cloud-key",
      target: "https://example.tmprl.cloud",
      metadata: %{"base" => "value"},
      timeout: 10_000
    }

    request = %{owner: self(), operation: :list_namespaces}

    assert {:ok, :response} =
             Client.rpc(client, Stub, :call, request,
               metadata: %{"request" => "value"},
               timeout: 1_000
             )

    assert_receive {:cloud_rpc, :channel, ^request, options}
    assert options[:timeout] == 1_000
    assert options[:metadata]["authorization"] == "Bearer cloud-key"
    assert options[:metadata]["base"] == "value"
    assert options[:metadata]["request"] == "value"
  end

  test "preserves an existing Bearer prefix" do
    client = %Client{channel: :channel, api_key: "Bearer token"}
    request = %{owner: self()}

    assert {:ok, :response} = Client.rpc(client, Stub, :call, request)
    assert_receive {:cloud_rpc, :channel, ^request, options}
    assert options[:metadata]["authorization"] == "Bearer token"
  end

  describe "credential rotation" do
    test "a callable api key is resolved per request, not once at construction" do
      {:ok, keys} = Agent.start_link(fn -> ["key-1", "key-2"] end)

      client = %Client{
        channel: :channel,
        api_key: fn -> Agent.get_and_update(keys, fn [key | rest] -> {key, rest} end) end
      }

      request = %{owner: self()}

      assert {:ok, :response} = Client.rpc(client, Stub, :call, request)
      assert {:ok, :response} = Client.rpc(client, Stub, :call, request)

      assert_receive {:cloud_rpc, :channel, ^request, first}
      assert_receive {:cloud_rpc, :channel, ^request, second}

      assert first[:metadata]["authorization"] == "Bearer key-1"
      assert second[:metadata]["authorization"] == "Bearer key-2"
    end

    test "a callable api key that already carries the prefix is left alone" do
      client = %Client{channel: :channel, api_key: fn -> "Bearer rotated" end}
      request = %{owner: self()}

      assert {:ok, :response} = Client.rpc(client, Stub, :call, request)
      assert_receive {:cloud_rpc, :channel, ^request, options}
      assert options[:metadata]["authorization"] == "Bearer rotated"
    end

    test "a callable api key that resolves to nothing sends no authorization" do
      client = %Client{channel: :channel, api_key: fn -> nil end}
      request = %{owner: self()}

      assert {:ok, :response} = Client.rpc(client, Stub, :call, request)
      assert_receive {:cloud_rpc, :channel, ^request, options}
      refute Map.has_key?(options[:metadata], "authorization")
    end

    test "connect/1 refuses an api key that is neither a string nor a zero-arity function" do
      assert_raise ArgumentError, ~r/:api_key must be a string or a zero-arity function/, fn ->
        Client.connect(api_key: :not_a_key)
      end

      assert_raise ArgumentError, ~r/:api_key must be a string or a zero-arity function/, fn ->
        Client.connect(api_key: fn _resolved -> "key" end)
      end
    end
  end

  describe "caller-supplied authorization" do
    test "a per-call authorization header wins over the configured key" do
      client = %Client{channel: :channel, api_key: "cloud-key"}
      request = %{owner: self()}

      assert {:ok, :response} =
               Client.rpc(client, Stub, :call, request,
                 metadata: %{"authorization" => "Bearer delegated"}
               )

      assert_receive {:cloud_rpc, :channel, ^request, options}
      assert options[:metadata]["authorization"] == "Bearer delegated"
    end

    test "an authorization header on the client survives the configured key" do
      client = %Client{
        channel: :channel,
        api_key: "cloud-key",
        metadata: %{"authorization" => "Bearer connect-time"}
      }

      request = %{owner: self()}

      assert {:ok, :response} = Client.rpc(client, Stub, :call, request)
      assert_receive {:cloud_rpc, :channel, ^request, options}
      assert options[:metadata]["authorization"] == "Bearer connect-time"
    end

    test "a scoped authorization header survives the configured key" do
      client = %Client{channel: :channel, api_key: "cloud-key"}
      request = %{owner: self()}

      Client.with_context(client, [metadata: %{"authorization" => "Bearer scoped"}], fn scoped ->
        assert {:ok, :response} = Client.rpc(scoped, Stub, :call, request)
      end)

      assert_receive {:cloud_rpc, :channel, ^request, options}
      assert options[:metadata]["authorization"] == "Bearer scoped"
    end

    test "a callable key is not even invoked when the caller supplied authorization" do
      client = %Client{
        channel: :channel,
        api_key: fn -> raise "the configured key must not be resolved" end
      }

      request = %{owner: self()}

      assert {:ok, :response} =
               Client.rpc(client, Stub, :call, request,
                 metadata: %{"authorization" => "Bearer delegated"}
               )

      assert_receive {:cloud_rpc, :channel, ^request, options}
      assert options[:metadata]["authorization"] == "Bearer delegated"
    end
  end
end
