defmodule Temporal.Client.NexusClientTest do
  @moduledoc """
  The client-side Nexus operation API, against a terminal interceptor rather than a server.

  What matters here is the request that would go on the wire, the poll loop's stopping condition,
  and that every operation reaches its semantic interception stage.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Client.{Connection, Nexus, NexusOperationHandle}

  defmodule StageInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:stage, operation, input})
      next.(input)
    end
  end

  defmodule Terminal do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})

      case input.rpc do
        :poll_nexus_operation_execution ->
          {:ok,
           %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{
             run_id: "run-1",
             outcome: {:result, Connection.encode_one(input.connection, :charged)}
           }}

        :start_nexus_operation_execution ->
          {:ok, %{run_id: "run-1", started: true}}

        :list_nexus_operation_executions ->
          {:ok, %{operations: [], next_page_token: <<>>}}

        _other ->
          {:ok, %{}}
      end
    end
  end

  defp connection(interceptors) do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns-1",
      identity: "client",
      interceptors: interceptors,
      long_poll_timeout: 70_000
    }
  end

  defp client, do: Nexus.new(connection([{StageInterceptor, self()}, {Terminal, self()}]))

  defp handle,
    do:
      NexusOperationHandle.new(
        connection([{StageInterceptor, self()}, {Terminal, self()}]),
        "charge-1",
        run_id: "run-1",
        endpoint: "payments",
        service: "billing",
        operation: "charge"
      )

  describe "start/6" do
    test "sends the endpoint, service, operation, and a single encoded input" do
      assert {:ok, %NexusOperationHandle{} = started} =
               Nexus.start(client(), "payments", "billing", "charge", %{amount: 500},
                 id: "charge-1"
               )

      assert started.operation_id == "charge-1"
      assert started.run_id == "run-1"

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.endpoint == "payments"
      assert request.service == "billing"
      assert request.operation == "charge"
      assert request.operation_id == "charge-1"
      assert request.namespace == "ns-1"
      assert %Payload{} = request.input
    end

    test "the handle carries the addressing a failure needs to name the operation" do
      assert {:ok, started} =
               Nexus.start(client(), "payments", "billing", "charge", %{}, id: "charge-1")

      assert started.endpoint == "payments"
      assert started.service == "billing"
      assert started.operation == "charge"
    end

    test "policies default to allow-duplicate and fail-on-conflict" do
      Nexus.start(client(), "payments", "billing", "charge", %{}, id: "charge-1")

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.id_reuse_policy == :NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE
      assert request.id_conflict_policy == :NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL
    end

    test "use_existing makes a retried start idempotent" do
      Nexus.start(client(), "payments", "billing", "charge", %{},
        id: "charge-1",
        id_conflict_policy: :use_existing,
        id_reuse_policy: :reject_duplicate
      )

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.id_conflict_policy == :NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING
      assert request.id_reuse_policy == :NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE
    end

    test "an unknown policy is named rather than sent as nil" do
      assert_raise ArgumentError, ~r/expected one of/, fn ->
        Nexus.start(client(), "payments", "billing", "charge", %{},
          id: "charge-1",
          id_conflict_policy: :whatever
        )
      end
    end

    test "Nexus headers go on the wire as plain strings, not payloads" do
      Nexus.start(client(), "payments", "billing", "charge", %{},
        id: "charge-1",
        headers: [{"X-Tenant", "acme"}, {:trace_id, 42}]
      )

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.nexus_header == %{"X-Tenant" => "acme", "trace_id" => "42"}
    end

    test "no headers sends an empty map rather than nil" do
      Nexus.start(client(), "payments", "billing", "charge", %{}, id: "charge-1")

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.nexus_header == %{}
    end

    test "timeouts are converted" do
      Nexus.start(client(), "payments", "billing", "charge", %{},
        id: "charge-1",
        schedule_to_close_timeout: {30, :second},
        start_to_close_timeout: {10, :second}
      )

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.schedule_to_close_timeout.seconds == 30
      assert request.start_to_close_timeout.seconds == 10
      assert request.schedule_to_start_timeout == nil
    end

    test "a missing id is rejected at the call, not by the server" do
      assert_raise KeyError, fn ->
        Nexus.start(client(), "payments", "billing", "charge", %{}, [])
      end
    end

    test "routes through :start_nexus_operation before conversion" do
      Nexus.start(client(), "payments", "billing", "charge", %{amount: 500}, id: "charge-1")

      assert_received {:stage, :start_nexus_operation, input}
      assert input.endpoint == "payments"
      assert input.input == %{amount: 500}
    end

    test "an interceptor can redirect the endpoint" do
      defmodule Redirector do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:start_nexus_operation]

        @impl true
        def intercept(:start_nexus_operation, input, next, _config),
          do: next.(%{input | endpoint: "payments-staging"})
      end

      client = Nexus.new(connection([{Redirector, nil}, {Terminal, self()}]))
      Nexus.start(client, "payments", "billing", "charge", %{}, id: "charge-1")

      assert_received {:rpc, :start_nexus_operation_execution, request}
      assert request.endpoint == "payments-staging"
    end
  end

  describe "result/2" do
    test "decodes the operation's result" do
      assert {:ok, :charged} = NexusOperationHandle.result(handle())

      assert_received {:rpc, :poll_nexus_operation_execution, request}
      assert request.operation_id == "charge-1"
      assert request.run_id == "run-1"
      assert request.wait_stage == :NEXUS_OPERATION_WAIT_STAGE_CLOSED
    end

    test "wait_stage: :started returns as soon as the operation starts" do
      NexusOperationHandle.result(handle(), wait_stage: :started)

      assert_received {:rpc, :poll_nexus_operation_execution, request}
      assert request.wait_stage == :NEXUS_OPERATION_WAIT_STAGE_STARTED
    end

    test "wait_stage: :started reports a started operation that has no outcome yet" do
      defmodule StartedTerminal do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:client_rpc]

        @impl true
        def intercept(:client_rpc, _input, _next, owner) do
          send(owner, :polled)

          {:ok,
           %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{
             run_id: "run-1",
             wait_stage: :NEXUS_OPERATION_WAIT_STAGE_STARTED
           }}
        end
      end

      handle = NexusOperationHandle.new(connection([{StartedTerminal, self()}]), "charge-1")

      assert {:ok, :started} = NexusOperationHandle.result(handle, wait_stage: :started)
      assert_received :polled
      refute_received :polled
    end

    test "an unknown wait stage is named" do
      assert_raise ArgumentError, ~r/:wait_stage must be one of/, fn ->
        NexusOperationHandle.result(handle(), wait_stage: :someday)
      end
    end

    test "the long poll defaults to the connection's long-poll timeout" do
      NexusOperationHandle.result(handle())

      assert_received {:stage, :nexus_operation_result, _input}
      assert_received {:rpc, :poll_nexus_operation_execution, _request}
    end

    test "a failed operation becomes a NexusOperationError naming the operation" do
      defmodule FailingTerminal do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:client_rpc]

        @impl true
        def intercept(:client_rpc, _input, _next, _config) do
          {:ok,
           %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{
             run_id: "run-1",
             outcome: {:failure, %Temporal.Api.Failure.V1.Failure{message: "card declined"}}
           }}
        end
      end

      handle =
        NexusOperationHandle.new(connection([{FailingTerminal, nil}]), "charge-1",
          endpoint: "payments",
          service: "billing",
          operation: "charge"
        )

      assert {:error, %Temporal.Failure.NexusOperationError{} = error} =
               NexusOperationHandle.result(handle)

      assert error.message == "card declined"
      assert error.endpoint == "payments"
      assert error.service == "billing"
      assert error.operation == "charge"
      assert error.operation_token == "charge-1"
    end

    test "a poll that returns neither result nor failure is polled again, not reported as empty" do
      defmodule EventualTerminal do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:client_rpc]

        @impl true
        def intercept(:client_rpc, input, _next, owner) do
          send(owner, :polled)

          if Process.get(:polled_once) do
            {:ok,
             %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{
               run_id: "run-1",
               outcome: {:result, Connection.encode_one(input.connection, :charged)}
             }}
          else
            Process.put(:polled_once, true)

            {:ok,
             %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{run_id: "run-1"}}
          end
        end
      end

      handle = NexusOperationHandle.new(connection([{EventualTerminal, self()}]), "charge-1")

      assert {:ok, :charged} = NexusOperationHandle.result(handle)

      assert_received :polled
      assert_received :polled
    end

    test "a deadline stops the poll loop instead of spinning on a stuck operation" do
      defmodule NeverTerminal do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:client_rpc]

        @impl true
        def intercept(:client_rpc, _input, _next, _config),
          do:
            {:ok,
             %Temporal.Api.Workflowservice.V1.PollNexusOperationExecutionResponse{run_id: "run-1"}}
      end

      handle = NexusOperationHandle.new(connection([{NeverTerminal, nil}]), "charge-1")

      assert {:error, :timeout} = NexusOperationHandle.result(handle, deadline: 0)
    end
  end

  describe "handle operations" do
    test "describe includes input and outcome by default" do
      NexusOperationHandle.describe(handle())

      assert_received {:rpc, :describe_nexus_operation_execution, request}
      assert request.operation_id == "charge-1"
      assert request.include_input
      assert request.include_outcome

      assert_received {:stage, :describe_nexus_operation, %{operation_id: "charge-1"}}
    end

    test "cancel and terminate carry the reason and identity" do
      NexusOperationHandle.cancel(handle(), "customer withdrew")

      assert_received {:rpc, :request_cancel_nexus_operation_execution, request}
      assert request.reason == "customer withdrew"
      assert request.identity == "client"
      assert_received {:stage, :cancel_nexus_operation, %{reason: "customer withdrew"}}

      NexusOperationHandle.terminate(handle(), "stuck")

      assert_received {:rpc, :terminate_nexus_operation_execution, request}
      assert request.reason == "stuck"
      assert_received {:stage, :terminate_nexus_operation, %{reason: "stuck"}}
    end

    test "delete addresses the operation by id and run" do
      NexusOperationHandle.delete(handle())

      assert_received {:rpc, :delete_nexus_operation_execution, request}
      assert request.operation_id == "charge-1"
      assert request.run_id == "run-1"
    end

    test "a handle without a run id sends an empty string, matching the wire" do
      handle = NexusOperationHandle.new(connection([{Terminal, self()}]), "charge-1")

      NexusOperationHandle.describe(handle)

      assert_received {:rpc, :describe_nexus_operation_execution, %{run_id: ""}}
    end
  end

  describe "list, stream, and count" do
    test "list pages and routes through its stage" do
      Nexus.list(client(), "NexusService = 'billing'", page_size: 25)

      assert_received {:stage, :list_nexus_operations, %{query: "NexusService = 'billing'"}}
      assert_received {:rpc, :list_nexus_operation_executions, request}
      assert request.page_size == 25
      assert request.query == "NexusService = 'billing'"
    end

    test "stream follows pagination tokens" do
      defmodule PagingTerminal do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:client_rpc]

        @impl true
        def intercept(:client_rpc, input, _next, _config) do
          entry = fn id ->
            %Temporal.Api.Nexus.V1.NexusOperationExecutionListInfo{operation_id: id}
          end

          case input.request.next_page_token do
            <<>> ->
              {:ok, %{operations: Enum.map(~w(a b), entry), next_page_token: "page-2"}}

            "page-2" ->
              {:ok, %{operations: Enum.map(~w(c), entry), next_page_token: <<>>}}
          end
        end
      end

      client = Nexus.new(connection([{PagingTerminal, nil}]))

      assert Enum.map(Nexus.stream(client), & &1.operation_id) == ~w(a b c)
    end

    test "count routes through its stage" do
      Nexus.count(client(), "NexusService = 'billing'")

      assert_received {:stage, :count_nexus_operations, %{query: "NexusService = 'billing'"}}
      assert_received {:rpc, :count_nexus_operation_executions, request}
      assert request.query == "NexusService = 'billing'"
    end
  end

  test "get_handle addresses an operation the caller never started" do
    handle = Nexus.get_handle(client(), "charge-1", run_id: "run-9")

    assert handle.operation_id == "charge-1"
    assert handle.run_id == "run-9"
  end

  test "an interceptor declaring only :client_rpc never sees the new stages" do
    defmodule LegacyInterceptor do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def intercept(operation, input, next, owner) do
        send(owner, {:legacy, operation})
        next.(input)
      end
    end

    client = Nexus.new(connection([{LegacyInterceptor, self()}, {Terminal, self()}]))
    Nexus.start(client, "payments", "billing", "charge", %{}, id: "charge-1")

    assert_received {:legacy, :client_rpc}
    refute_received {:legacy, :start_nexus_operation}
  end

  test "Temporal.Client.nexus/1 returns a Nexus client on the same connection" do
    connection = connection([])
    client = %Temporal.Client{connection: connection}

    assert %Nexus{connection: ^connection} = Temporal.Client.nexus(client)
  end
end
