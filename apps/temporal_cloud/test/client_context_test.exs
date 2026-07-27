defmodule Temporal.Cloud.ClientContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Cloud.Client

  defmodule RecordingStub do
    @moduledoc false

    def get_namespace(_channel, request, options) do
      send(Process.get(:owner), {:call, request, options})
      {:ok, :namespace}
    end

    def create_namespace(_channel, request, options) do
      send(Process.get(:owner), {:call, request, options})
      Process.get(:responder).()
    end
  end

  setup do
    Process.put(:owner, self())
    Process.put(:responder, fn -> {:ok, :created} end)

    client = %Client{
      channel: nil,
      api_key: "key",
      target: "https://cloud",
      stub: RecordingStub,
      retry: Temporal.Common.Retry.config(initial_interval_ms: 1, max_interval_ms: 2)
    }

    {:ok, client: client}
  end

  describe "with_context/3" do
    test "applies metadata to every call in the block", %{client: client} do
      Client.with_context(client, [metadata: %{"x-request-id" => "abc"}], fn scoped ->
        Client.rpc(scoped, :get_namespace, %{})
        Client.rpc(scoped, :get_namespace, %{})
      end)

      for _ <- 1..2 do
        assert_received {:call, _request, options}
        assert options[:metadata]["x-request-id"] == "abc"
      end
    end

    test "a scoped deadline clamps a longer per-call timeout", %{client: client} do
      Client.with_context(client, [deadline: {1, :second}], fn scoped ->
        Client.rpc(scoped, nil, :get_namespace, %{}, timeout: 60_000)
      end)

      assert_received {:call, _request, options}
      assert options[:timeout] <= 1_000
    end

    test "a shorter per-call timeout wins over the scope", %{client: client} do
      Client.with_context(client, [deadline: {60, :second}], fn scoped ->
        Client.rpc(scoped, nil, :get_namespace, %{}, timeout: 50)
      end)

      assert_received {:call, _request, options}
      assert options[:timeout] == 50
    end

    test "the context does not leak outside the block", %{client: client} do
      Client.with_context(client, [metadata: %{"scoped" => "yes"}], fn scoped ->
        Client.rpc(scoped, :get_namespace, %{})
      end)

      assert_received {:call, _, _}

      Client.rpc(client, :get_namespace, %{})
      assert_received {:call, _request, options}
      refute Map.has_key?(options[:metadata], "scoped")
    end
  end

  describe "cancellation" do
    test "cancelling stops subsequent calls", %{client: client} do
      token = Client.cancellation_token()

      Client.with_context(client, [cancellation: token], fn scoped ->
        assert {:ok, :namespace} = Client.rpc(scoped, :get_namespace, %{})

        Client.cancel(token)
        Process.sleep(20)

        assert {:error, :cancelled} = Client.rpc(scoped, :get_namespace, %{})
      end)
    end

    test "an uncancelled token allows calls", %{client: client} do
      token = Client.cancellation_token()

      Client.with_context(client, [cancellation: token], fn scoped ->
        assert {:ok, :namespace} = Client.rpc(scoped, :get_namespace, %{})
      end)
    end
  end

  describe "retry classification" do
    test "a read retries a transient failure", %{client: client} do
      {:ok, agent} = Agent.start_link(fn -> 1 end)

      Process.put(:responder, fn ->
        if Agent.get_and_update(agent, &{&1, 0}) == 1,
          do: {:error, %GRPC.RPCError{status: 14, message: "unavailable"}},
          else: {:ok, :created}
      end)

      assert {:ok, :namespace} = Client.rpc(client, :get_namespace, %{})
    end

    test "a mutating call without an async operation id does not retry", %{client: client} do
      Process.put(:responder, fn ->
        {:error, %GRPC.RPCError{status: 14, message: "unavailable"}}
      end)

      assert {:error, %GRPC.RPCError{status: 14}} =
               Client.rpc(client, :create_namespace, %{name: "n"})

      assert_received {:call, _, _}
      refute_received {:call, _, _}
    end

    test "a mutating call with an async operation id may retry", %{client: client} do
      {:ok, agent} = Agent.start_link(fn -> 1 end)

      Process.put(:responder, fn ->
        if Agent.get_and_update(agent, &{&1, 0}) == 1,
          do: {:error, %GRPC.RPCError{status: 14, message: "unavailable"}},
          else: {:ok, :created}
      end)

      assert {:ok, :created} =
               Client.rpc(client, :create_namespace, %{async_operation_id: "op-1"})
    end

    test "mutating?/1 recognises the mutating verbs" do
      for op <- [
            :create_namespace,
            :delete_user,
            :update_api_key,
            :set_current_version,
            :add_user_group_member,
            :rename_custom_search_attribute
          ] do
        assert Client.mutating?(op), "#{op} should be treated as mutating"
      end

      for op <- [:get_namespace, :get_users, :list_api_keys] do
        refute Client.mutating?(op), "#{op} should not be treated as mutating"
      end
    end

    test "idempotent?/1 keys off the async operation id" do
      assert Client.idempotent?(%{async_operation_id: "op-1"})
      refute Client.idempotent?(%{async_operation_id: ""})
      refute Client.idempotent?(%{async_operation_id: nil})
      refute Client.idempotent?(%{})
    end
  end
end
