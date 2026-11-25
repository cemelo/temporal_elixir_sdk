defmodule Temporal.Worker.NexusCompletionCallbackTest do
  @moduledoc """
  Nexus handler callbacks: registering one on a standalone operation, and a handler receiving the
  completion the server sends.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Api.Nexus.V1
  alias Temporal.Api.Notificationservice.V1.OnCompleteRequest
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Nexus.Completion
  alias Temporal.Worker.Executor.Nexus

  defmodule Handler do
    use Temporal.Nexus, service: "notify"

    def execute("on-complete", %Completion{} = completion, _context) do
      send(Process.get(:nexus_test_owner), {:completion, completion})
      {:ok, :noted}
    end

    def cancel(_operation, _token, _context), do: :ok
  end

  defmodule Rpc do
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})

      case input.rpc do
        :start_nexus_operation_execution ->
          {:ok, %WS.StartNexusOperationExecutionResponse{run_id: "run-1"}}

        _other ->
          {:ok, %{operation: input.rpc}}
      end
    end
  end

  setup do
    Process.put(:nexus_test_owner, self())

    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Rpc, self()}]
    }

    options = [
      connection: connection,
      namespace: "default",
      task_queue: "queue",
      nexus: %{"notify" => Handler}
    ]

    %{connection: connection, options: options}
  end

  defp envelope(message_type, data) do
    %Payload{
      metadata: %{
        "encoding" => "binary/protobuf",
        "messageType" => message_type,
        "__temporal_system_payload" => "true"
      },
      data: data
    }
  end

  defp task(payload) do
    request = %V1.Request{
      endpoint: "endpoint",
      variant:
        {:start_operation,
         %V1.StartOperationRequest{
           service: "notify",
           operation: "on-complete",
           request_id: "request-id",
           payload: payload
         }}
    }

    %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
  end

  test "a completion notification reaches the handler decoded", context do
    on_complete = %OnCompleteRequest{
      result: {:success, Connection.encode_one(context.connection, %{total: 3})},
      source_context: Connection.encode_one(context.connection, {:order, 7})
    }

    payload =
      envelope(
        "temporal.api.notificationservice.v1.OnCompleteRequest",
        OnCompleteRequest.encode(on_complete)
      )

    assert {:ok, _} = Nexus.execute(task(payload), context.options)

    assert_receive {:completion,
                    %Completion{result: {:ok, %{total: 3}}, source_context: {:order, 7}}}

    assert_receive {:rpc, :respond_nexus_task_completed, _request}
  end

  test "a failed source operation arrives as an error with the decoded failure", context do
    on_complete = %OnCompleteRequest{
      result: {:failure, %Temporal.Api.Failure.V1.Failure{message: "source failed"}}
    }

    payload =
      envelope(
        "temporal.api.notificationservice.v1.OnCompleteRequest",
        OnCompleteRequest.encode(on_complete)
      )

    assert {:ok, _} = Nexus.execute(task(payload), context.options)

    assert_receive {:completion, %Completion{result: {:error, failure}, source_context: nil}}
    assert Exception.message(failure) =~ "source failed"
  end

  test "an unknown server message is failed retryably, never handed to the handler", context do
    payload = envelope("temporal.api.somethingelse.v1.Mystery", "bytes")

    Nexus.execute(task(payload), context.options)

    refute_received {:completion, _completion}
    assert_receive {:rpc, rpc, request}
    assert rpc in [:respond_nexus_task_failed, :respond_nexus_task_completed]
    assert inspect(request) =~ "unsupported system Nexus request type"
  end

  test "an ordinary input is still decoded by the data converter", context do
    assert Completion.system_payload?(envelope("x", "")) == true
    refute Completion.system_payload?(Connection.encode_one(context.connection, 1))
  end

  describe "per-endpoint encryption" do
    defmodule EndpointCodec do
      @moduledoc false
      # Stands in for a codec that picks its key from the Nexus endpoint: it records the context
      # it was handed and tags the payload with the endpoint it encoded under.
      @behaviour Temporal.Common.PayloadCodec

      @impl true
      def encode(payloads, context) do
        send(Process.get(:nexus_test_owner), {:codec, :encode, context})

        {:ok,
         Enum.map(payloads, fn payload ->
           %Payload{
             metadata: %{
               "encoding" => "binary/endpoint",
               "endpoint" => context.nexus_endpoint || ""
             },
             data: Payload.encode(payload)
           }
         end)}
      end

      @impl true
      def decode(payloads, context) do
        send(Process.get(:nexus_test_owner), {:codec, :decode, context})

        {:ok,
         Enum.map(payloads, fn
           %Payload{metadata: %{"encoding" => "binary/endpoint"}, data: data} ->
             Payload.decode(data)

           payload ->
             payload
         end)}
      end
    end

    defmodule Echo do
      use Temporal.Nexus, service: "echo"

      def execute("echo", input, _context), do: {:ok, input}
      def cancel(_operation, _token, _context), do: :ok
    end

    test "a handler reads its input and writes its result under the operation's identity",
         context do
      connection = %{context.connection | payload_codecs: [EndpointCodec]}

      caller =
        Connection.with_serialization_context(connection,
          nexus_endpoint: "payments",
          nexus_service: "echo",
          nexus_operation: "echo"
        )

      request = %V1.Request{
        endpoint: "payments",
        variant:
          {:start_operation,
           %V1.StartOperationRequest{
             service: "echo",
             operation: "echo",
             request_id: "request-id",
             payload: Connection.encode_one(caller, %{amount: 5})
           }}
      }

      options =
        context.options
        |> Keyword.put(:connection, connection)
        |> Keyword.put(:nexus, %{"echo" => Echo})

      assert {:ok, _} =
               Nexus.execute(
                 %WS.PollNexusTaskQueueResponse{task_token: "token", request: request},
                 options
               )

      assert_receive {:codec, :encode, %{nexus_endpoint: "payments"}}
      assert_receive {:codec, :decode, handler_decode}
      assert handler_decode.nexus_endpoint == "payments"
      assert handler_decode.nexus_service == "echo"
      assert handler_decode.nexus_operation == "echo"

      assert_receive {:rpc, :respond_nexus_task_completed, completed}
      assert {:start_operation, %{variant: {:sync_success, sync}}} = completed.response.variant
      # The result is encoded under the same endpoint, so the caller's codec finds its key.
      assert sync.payload.metadata["endpoint"] == "payments"
      assert Connection.decode_one(caller, sync.payload) == %{amount: 5}
    end
  end

  describe "registering a callback" do
    test "the client builds a nexus_handler callback with an encoded source context", context do
      client = Temporal.Client.Nexus.new(context.connection)

      assert {:ok, _handle} =
               Temporal.Client.Nexus.start(client, "endpoint", "billing", "charge", %{amount: 5},
                 id: "charge-1",
                 completion_callbacks: [
                   [
                     service: "notify",
                     operation: "on-complete",
                     task_queue: "queue",
                     source_context: {:order, 7}
                   ]
                 ]
               )

      assert_receive {:rpc, :start_nexus_operation_execution, request}
      assert [callback] = request.completion_callbacks
      assert {:nexus_handler, handler} = callback.variant
      assert handler.task_queue_name == "queue"
      assert handler.service == "notify"
      assert handler.operation == "on-complete"
      assert Connection.decode_one(context.connection, handler.source_context) == {:order, 7}
    end

    test "an incomplete callback is refused before anything is sent", context do
      client = Temporal.Client.Nexus.new(context.connection)

      assert_raise ArgumentError, ~r/needs :service, :operation and :task_queue/, fn ->
        Temporal.Client.Nexus.start(client, "endpoint", "billing", "charge", %{},
          id: "charge-1",
          completion_callbacks: [[service: "notify"]]
        )
      end

      refute_received {:rpc, :start_nexus_operation_execution, _request}
    end
  end
end
