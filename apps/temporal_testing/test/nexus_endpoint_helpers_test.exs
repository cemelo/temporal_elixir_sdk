defmodule Temporal.Testing.NexusEndpointHelpersTest do
  @moduledoc """
  The Endpoint helpers on `TestWorkflowEnvironment`.

  Covered against a terminal interceptor rather than a live server: what matters here is the spec
  that would be sent and that cleanup always runs, neither of which needs a server to observe.
  """

  use ExUnit.Case, async: true

  alias Temporal.Testing.TestWorkflowEnvironment, as: Env

  defmodule Terminal do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})

      case input.rpc do
        :create_nexus_endpoint ->
          {:ok, %{endpoint: %{id: "endpoint-id", version: 1, spec: input.request.spec}}}

        :get_nexus_endpoint ->
          {:ok, %{endpoint: %{id: "endpoint-id", version: 1, spec: nil}}}

        :delete_nexus_endpoint ->
          {:ok, %{}}
      end
    end
  end

  defp environment(interceptors) do
    %Env{
      mode: :existing,
      target: "localhost:7233",
      client: %Temporal.Client{
        connection: %Temporal.Client.Connection{
          channel: nil,
          target: "localhost:7233",
          namespace: "ns-1",
          identity: "client",
          interceptors: interceptors
        }
      }
    }
  end

  test "an Endpoint points at a Worker in the environment's namespace" do
    assert {:ok, endpoint} =
             Env.create_nexus_endpoint(environment([{Terminal, self()}]), task_queue: "tq-1")

    assert endpoint.id == "endpoint-id"
    assert endpoint.name =~ ~r/^test-endpoint-\d+$/

    assert_received {:rpc, :create_nexus_endpoint, request}
    assert {:worker, worker} = request.spec.target.variant
    assert worker.namespace == "ns-1"
    assert worker.task_queue == "tq-1"
  end

  test "the generated name is unique, so two test files never route to each other's Worker" do
    environment = environment([{Terminal, self()}])

    assert {:ok, first} = Env.create_nexus_endpoint(environment, task_queue: "tq-1")
    assert {:ok, second} = Env.create_nexus_endpoint(environment, task_queue: "tq-1")

    assert first.name != second.name
  end

  test "an explicit name and namespace win" do
    assert {:ok, endpoint} =
             Env.create_nexus_endpoint(environment([{Terminal, self()}]),
               name: "payments",
               namespace: "other-ns",
               task_queue: "tq-1"
             )

    assert endpoint.name == "payments"

    assert_received {:rpc, :create_nexus_endpoint, request}
    assert {:worker, %{namespace: "other-ns"}} = request.spec.target.variant
  end

  test "an external target needs no task queue" do
    assert {:ok, _endpoint} =
             Env.create_nexus_endpoint(environment([{Terminal, self()}]),
               url: "https://example.test/nexus"
             )

    assert_received {:rpc, :create_nexus_endpoint, request}
    assert {:external, %{url: "https://example.test/nexus"}} = request.spec.target.variant
  end

  describe "with_nexus_endpoint/3" do
    test "returns the block's value and deletes the Endpoint" do
      environment = environment([{Terminal, self()}])

      assert :block_result =
               Env.with_nexus_endpoint(environment, [task_queue: "tq-1"], fn endpoint ->
                 assert endpoint.id == "endpoint-id"
                 :block_result
               end)

      assert_received {:rpc, :create_nexus_endpoint, _}
      assert_received {:rpc, :delete_nexus_endpoint, %{id: "endpoint-id"}}
    end

    test "deletes the Endpoint even when the block raises" do
      environment = environment([{Terminal, self()}])

      assert_raise RuntimeError, "boom", fn ->
        Env.with_nexus_endpoint(environment, [task_queue: "tq-1"], fn _endpoint ->
          raise "boom"
        end)
      end

      assert_received {:rpc, :delete_nexus_endpoint, %{id: "endpoint-id"}}
    end
  end

  test "deleting an Endpoint that is already gone is not an error" do
    defmodule NotFound do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def operations, do: [:client_rpc]

      @impl true
      def intercept(:client_rpc, _input, _next, _config),
        do: {:error, %GRPC.RPCError{status: 5, message: "not found"}}
    end

    assert Env.delete_nexus_endpoint(environment([{NotFound, nil}]), "endpoint-id") == :ok
  end
end
