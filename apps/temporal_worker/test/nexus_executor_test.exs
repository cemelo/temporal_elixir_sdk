defmodule Temporal.Worker.NexusExecutorTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Nexus.V1
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Worker.Executor.Nexus

  defmodule ServiceHandler do
    use Temporal.Nexus, service: "test-service"

    def execute("sync", input, context), do: {:ok, {input, context.service, context.endpoint}}
    def execute("async", _input, _context), do: {:async, "operation-token"}
    def execute("error", _input, _context), do: {:error, "operation failed"}
    def execute("raise", _input, _context), do: raise("handler crashed")
    def execute("context", _input, context), do: {:ok, context}
    def execute("plain", input, _context), do: {:plain_result, input}

    def cancel(operation, token, context) do
      send(Process.get(:nexus_test_owner), {:service_cancelled, operation, token, context})

      cond do
        token == "fail-token" -> {:error, "cancellation failed"}
        token == "raise-token" -> raise "cancellation crashed"
        true -> :ok
      end
    end
  end

  defmodule RpcInterceptor do
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})
      {:ok, %{operation: input.rpc}}
    end
  end

  setup do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{RpcInterceptor, self()}]
    }

    options = [
      connection: connection,
      namespace: "default",
      task_queue: "queue",
      nexus: %{"test-service" => ServiceHandler}
    ]

    %{connection: connection, options: options}
  end

  test "completes synchronous Nexus operations with encoded results", context do
    task = start_task(context.connection, "sync", %{amount: 42})

    assert {:ok, %{operation: :respond_nexus_task_completed}} =
             Nexus.execute(task, context.options)

    assert_receive {:rpc, :respond_nexus_task_completed, request}
    assert request.task_token == "task-token"

    assert {:start_operation, start_response} = request.response.variant
    assert {:sync_success, sync} = start_response.variant

    assert Connection.decode_one(context.connection, sync.payload) ==
             {%{amount: 42}, "test-service", "endpoint"}
  end

  test "provides callback and envelope metadata to Nexus handlers", context do
    scheduled_time = %Google.Protobuf.Timestamp{seconds: 1_700_000_000}
    capabilities = %V1.Request.Capabilities{temporal_failure_responses: true}

    request = %V1.Request{
      endpoint: "endpoint",
      header: %{"request-header" => "value"},
      scheduled_time: scheduled_time,
      capabilities: capabilities,
      variant:
        {:start_operation,
         %V1.StartOperationRequest{
           service: "test-service",
           operation: "context",
           request_id: "request-id",
           callback: "https://callback.test/complete",
           callback_header: %{"authorization" => "secret"},
           links: [%V1.Link{url: "temporal://workflow", type: "workflow"}]
         }}
    }

    task = %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
    assert {:ok, _} = Nexus.execute(task, context.options)
    assert_receive {:rpc, :respond_nexus_task_completed, completed}
    assert {:start_operation, start_response} = completed.response.variant
    assert {:sync_success, sync} = start_response.variant
    decoded = Connection.decode_one(context.connection, sync.payload)
    assert decoded.callback == "https://callback.test/complete"
    assert decoded.callback_headers == %{"authorization" => "secret"}
    assert decoded.headers == %{"request-header" => "value"}
    assert decoded.links == [%V1.Link{url: "temporal://workflow", type: "workflow"}]
    assert decoded.scheduled_time == scheduled_time
    assert decoded.capabilities == capabilities
  end

  test "treats a plain handler return as a synchronous result", context do
    assert {:ok, _} = Nexus.execute(start_task(context.connection, "plain", 42), context.options)
    assert_receive {:rpc, :respond_nexus_task_completed, request}
    assert {:start_operation, start_response} = request.response.variant
    assert {:sync_success, sync} = start_response.variant
    assert Connection.decode_one(context.connection, sync.payload) == {:plain_result, 42}
  end

  test "completes asynchronous Nexus operations with a durable token", context do
    assert {:ok, _} = Nexus.execute(start_task(context.connection, "async", nil), context.options)
    assert_receive {:rpc, :respond_nexus_task_completed, request}
    assert {:start_operation, start_response} = request.response.variant
    assert {:async_success, async} = start_response.variant
    assert async.operation_id == "operation-token"
    assert async.operation_token == "operation-token"
  end

  test "reports handler errors, raised exceptions, and unregistered services", context do
    for {task, expected_message} <- [
          {start_task(context.connection, "error", nil), "operation failed"},
          {start_task(context.connection, "raise", nil), "handler crashed"},
          {start_task(context.connection, "sync", nil, "missing-service"),
           "no Nexus service registered"}
        ] do
      assert {:ok, %{operation: :respond_nexus_task_failed}} =
               Nexus.execute(task, context.options)

      assert_receive {:rpc, :respond_nexus_task_failed, failed}
      assert failed.failure.message =~ expected_message
    end
  end

  describe "handler error taxonomy" do
    test "a permanent condition is reported non-retryable, not retried forever", context do
      task = start_task(context.connection, "sync", nil, "missing-service")

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "NOT_FOUND"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    test "an unparseable request is NOT_IMPLEMENTED rather than retryable", context do
      assert {:ok, _} = Nexus.execute(%{task_token: "t", request: nil}, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert failed.error.error_type == "NOT_IMPLEMENTED"
      assert failed.error.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    test "an unexpected error stays retryable INTERNAL", context do
      task = start_task(context.connection, "raise", nil)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "INTERNAL"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
    end

    test "a handler that raises NexusHandlerError chooses its own type", context do
      defmodule TypedHandler do
        use Temporal.Nexus, service: "typed-service"

        def execute("gone", _input, _context) do
          raise Temporal.Failure.NexusHandlerError,
            type: "RESOURCE_EXHAUSTED",
            message: "quota exceeded"
        end
      end

      options = Keyword.put(context.options, :nexus, %{"typed-service" => TypedHandler})
      task = start_task(context.connection, "gone", nil, "typed-service")

      assert {:ok, _} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "RESOURCE_EXHAUSTED"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      assert failed.failure.message =~ "quota exceeded"
    end

    test "a non-retryable ApplicationError keeps its own retry decision", context do
      defmodule PermanentHandler do
        use Temporal.Nexus, service: "permanent-service"

        def execute("nope", _input, _context) do
          raise Temporal.Failure.ApplicationError,
            message: "will never work",
            type: "Permanent",
            non_retryable: true
        end
      end

      options = Keyword.put(context.options, :nexus, %{"permanent-service" => PermanentHandler})
      task = start_task(context.connection, "nope", nil, "permanent-service")

      assert {:ok, _} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end
  end

  describe "failure encoding follows the server's advertised capability" do
    defmodule OutcomeHandler do
      @moduledoc false
      use Temporal.Nexus, service: "outcome-service"

      def execute("failed", _input, _context), do: {:operation_error, "no such customer"}
      def execute("cancelled", _input, _context), do: {:operation_cancelled, "caller went away"}
      def execute("boom", _input, _context), do: {:error, "database unavailable"}
    end

    setup context do
      %{options: Keyword.put(context.options, :nexus, %{"outcome-service" => OutcomeHandler})}
    end

    test "a capable server receives the Temporal failure, typed for the caller", context do
      task = capability_task(context.connection, "failed", true)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, %V1.StartOperationResponse{variant: {:failure, failure}}} =
               completed.response.variant

      assert failure.message =~ "no such customer"
      assert {:application_failure_info, info} = failure.failure_info
      assert info.type == "OperationError"
      assert info.non_retryable
    end

    test "a cancelled operation is a CancelledFailure, not an application error", context do
      task = capability_task(context.connection, "cancelled", true)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, %V1.StartOperationResponse{variant: {:failure, failure}}} =
               completed.response.variant

      assert {:canceled_failure_info, _info} = failure.failure_info
    end

    test "a server without the capability receives the deprecated shape", context do
      task = capability_task(context.connection, "failed", false)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, %V1.StartOperationResponse{variant: {:operation_error, error}}} =
               completed.response.variant

      assert error.operation_state == "failed"
      assert error.failure.message =~ "no such customer"
    end

    test "a cancelled operation keeps its state on the deprecated shape", context do
      task = capability_task(context.connection, "cancelled", false)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, %V1.StartOperationResponse{variant: {:operation_error, error}}} =
               completed.response.variant

      assert error.operation_state == "canceled"
    end

    test "the embedded Nexus failure names what its details are", context do
      task = capability_task(context.connection, "failed", false)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, %V1.StartOperationResponse{variant: {:operation_error, error}}} =
               completed.response.variant

      assert error.failure.metadata["type"] == "temporal.api.failure.v1.Failure"

      assert {:ok, embedded} =
               Protobuf.JSON.decode(error.failure.details, Temporal.Api.Failure.V1.Failure)

      assert {:application_failure_info, info} = embedded.failure_info
      assert info.type == "OperationError"
      assert info.non_retryable
    end

    test "a capable server receives the handler failure on the Temporal field", context do
      task = capability_task(context.connection, "boom", true)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert failed.error == nil
      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "INTERNAL"
    end

    test "a server without the capability receives a legacy HandlerError", context do
      task = capability_task(context.connection, "boom", false)

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert failed.failure == nil
      assert %V1.HandlerError{} = failed.error
      assert failed.error.error_type == "INTERNAL"
      assert failed.error.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      assert failed.error.failure.message =~ "database unavailable"
      assert failed.error.failure.metadata["type"] == "temporal.api.failure.v1.Failure"

      assert {:ok, embedded} =
               Protobuf.JSON.decode(failed.error.failure.details, Temporal.Api.Failure.V1.Failure)

      assert {:nexus_handler_failure_info, _info} = embedded.failure_info
    end

    test "the legacy HandlerError carries the type the taxonomy chose", context do
      task = capability_task(context.connection, "missing", false, "no-such-service")

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert failed.error.error_type == "NOT_FOUND"
      assert failed.error.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    defp capability_task(connection, operation, capable?, service \\ "outcome-service") do
      %WS.PollNexusTaskQueueResponse{
        task_token: "task-token",
        request: %V1.Request{
          endpoint: "endpoint",
          capabilities: %V1.Request.Capabilities{temporal_failure_responses: capable?},
          variant:
            {:start_operation,
             %V1.StartOperationRequest{
               service: service,
               operation: operation,
               payload: Connection.encode_one(connection, nil)
             }}
        }
      }
    end
  end

  describe "permanent conditions the SDK itself reports" do
    test "an operation the service does not declare is NOT_FOUND", context do
      defmodule DeclaringService do
        @moduledoc false
        use Temporal.Nexus.Service, service: "declaring-service"

        operation("declared", workflow: :ignored, workflow_id: "fixed")
      end

      options = Keyword.put(context.options, :nexus, %{"declaring-service" => DeclaringService})
      task = start_task(context.connection, "undeclared", nil, "declaring-service")

      assert {:ok, _} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "NOT_FOUND"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    test "an operation token that does not parse is BAD_REQUEST", context do
      defmodule TokenService do
        @moduledoc false
        use Temporal.Nexus, service: "token-service"

        def execute(_operation, _input, _context), do: {:ok, :unused}

        def cancel(_operation, token, context) do
          Temporal.Nexus.Service.cancel_operation(token, context)
        end
      end

      options = Keyword.put(context.options, :nexus, %{"token-service" => TokenService})

      task = %WS.PollNexusTaskQueueResponse{
        task_token: "task-token",
        request: %V1.Request{
          capabilities: %V1.Request.Capabilities{temporal_failure_responses: true},
          variant:
            {:cancel_operation,
             %V1.CancelOperationRequest{
               service: "token-service",
               operation: "whatever",
               operation_token: "not-a-token"
             }}
        }
      }

      assert {:ok, _} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "BAD_REQUEST"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    test "gRPC statuses that describe an unreachable state are not retried", context do
      defmodule GrpcService do
        @moduledoc false
        use Temporal.Nexus, service: "grpc-service"

        def execute(operation, _input, _context) do
          raise %GRPC.RPCError{status: String.to_integer(operation), message: "rpc failed"}
        end
      end

      options = Keyword.put(context.options, :nexus, %{"grpc-service" => GrpcService})

      for status <- ["6", "9", "11"] do
        task = start_task(context.connection, status, nil, "grpc-service")

        assert {:ok, _} = Nexus.execute(task, options)
        assert_receive {:rpc, :respond_nexus_task_failed, failed}

        assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
        assert info.type == "INTERNAL"

        assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE,
               "gRPC status #{status} should not be retried"
      end
    end

    test "an ordinary gRPC status keeps the retryability its type implies", context do
      defmodule RetryableGrpcService do
        @moduledoc false
        use Temporal.Nexus, service: "retryable-grpc-service"

        def execute(_operation, _input, _context) do
          raise %GRPC.RPCError{status: 13, message: "internal"}
        end
      end

      options =
        Keyword.put(context.options, :nexus, %{"retryable-grpc-service" => RetryableGrpcService})

      task = start_task(context.connection, "any", nil, "retryable-grpc-service")

      assert {:ok, _} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "INTERNAL"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
    end
  end

  describe "cancellation the worker cannot perform" do
    test "an unregistered service is reported, not acknowledged as cancelled", context do
      task = cancel_task("unregistered-service", "operation-token")

      assert {:ok, %{operation: :respond_nexus_task_failed}} =
               Nexus.execute(task, context.options)

      assert_receive {:rpc, :respond_nexus_task_failed, failed}
      refute_received {:rpc, :respond_nexus_task_completed, _completed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "NOT_FOUND"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    test "a service that cannot cancel is reported, not acknowledged", context do
      defmodule StartOnlyService do
        @moduledoc false
        use Temporal.Nexus, service: "start-only-service"

        def execute(_operation, _input, _context), do: {:async, "operation-token"}
      end

      options = Keyword.put(context.options, :nexus, %{"start-only-service" => StartOnlyService})
      task = cancel_task("start-only-service", "operation-token")

      assert {:ok, %{operation: :respond_nexus_task_failed}} = Nexus.execute(task, options)
      assert_receive {:rpc, :respond_nexus_task_failed, failed}

      assert {:nexus_handler_failure_info, info} = failed.failure.failure_info
      assert info.type == "NOT_IMPLEMENTED"
      assert info.retry_behavior == :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
    end

    defp cancel_task(service, token) do
      %WS.PollNexusTaskQueueResponse{
        task_token: "task-token",
        request: %V1.Request{
          capabilities: %V1.Request.Capabilities{temporal_failure_responses: true},
          variant:
            {:cancel_operation,
             %V1.CancelOperationRequest{
               service: service,
               operation: "async",
               operation_token: token
             }}
        }
      }
    end
  end

  describe "response links" do
    defmodule LinkingHandler do
      @moduledoc false
      use Temporal.Nexus, service: "linking-service"

      @link %Temporal.Api.Nexus.V1.Link{
        url:
          "temporal:///namespaces/callee/workflows/wf-1/run-1/history?referenceType=EventReference&eventID=1&eventType=WorkflowExecutionStarted",
        type: "temporal.api.common.v1.Link.WorkflowEvent"
      }

      def link, do: @link

      def execute("sync", _input, _context) do
        Temporal.Nexus.Context.put_outbound_link(@link)
        {:ok, :done}
      end

      def execute("async", _input, _context) do
        Temporal.Nexus.Context.put_outbound_link(@link)
        {:async, "operation-token"}
      end

      def execute("leaky", _input, _context) do
        Temporal.Nexus.Context.put_outbound_link(@link)
        raise "handler crashed after contributing a link"
      end

      def execute("none", _input, _context), do: {:ok, :done}
    end

    setup context do
      options = Keyword.put(context.options, :nexus, %{"linking-service" => LinkingHandler})
      %{options: options}
    end

    test "a synchronous response carries the handler's link", context do
      task = start_task(context.connection, "sync", nil, "linking-service")

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, start_response} = completed.response.variant
      assert {:sync_success, sync} = start_response.variant
      assert sync.links == [LinkingHandler.link()]

      assert {:sync_success, decoded} = round_trip(start_response).variant
      assert decoded.links == [LinkingHandler.link()]
    end

    test "an asynchronous response carries the handler's link", context do
      task = start_task(context.connection, "async", nil, "linking-service")

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, start_response} = completed.response.variant
      assert {:async_success, async} = start_response.variant
      assert async.links == [LinkingHandler.link()]

      assert {:async_success, decoded} = round_trip(start_response).variant
      assert decoded.links == [LinkingHandler.link()]
      assert decoded.operation_token == "operation-token"
    end

    test "an operation that contributed no link responds with none", context do
      task = start_task(context.connection, "none", nil, "linking-service")

      assert {:ok, _} = Nexus.execute(task, context.options)
      assert_receive {:rpc, :respond_nexus_task_completed, completed}

      assert {:start_operation, start_response} = completed.response.variant
      assert {:sync_success, sync} = start_response.variant
      assert sync.links == []
    end

    test "a link from a failed task does not reappear on the next one", context do
      assert {:ok, _} =
               Nexus.execute(
                 start_task(context.connection, "leaky", nil, "linking-service"),
                 context.options
               )

      assert_receive {:rpc, :respond_nexus_task_failed, _failed}

      assert {:ok, _} =
               Nexus.execute(
                 start_task(context.connection, "none", nil, "linking-service"),
                 context.options
               )

      assert_receive {:rpc, :respond_nexus_task_completed, completed}
      assert {:start_operation, start_response} = completed.response.variant
      assert {:sync_success, sync} = start_response.variant
      assert sync.links == []
    end

    defp round_trip(%V1.StartOperationResponse{} = response) do
      response |> V1.StartOperationResponse.encode() |> V1.StartOperationResponse.decode()
    end
  end

  test "dispatches cancellation to the registered Nexus service", context do
    Process.put(:nexus_test_owner, self())
    on_exit(fn -> Process.delete(:nexus_test_owner) end)

    request = %V1.Request{
      endpoint: "endpoint",
      header: %{"cancel" => "header"},
      variant:
        {:cancel_operation,
         %V1.CancelOperationRequest{
           service: "test-service",
           operation: "async",
           operation_id: "legacy-token",
           operation_token: "operation-token"
         }}
    }

    task = %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
    assert {:ok, _} = Nexus.execute(task, context.options)

    assert_receive {:service_cancelled, "async", "operation-token", cancellation_context}
    assert cancellation_context.headers == %{"cancel" => "header"}
    assert cancellation_context.endpoint == "endpoint"
    assert_receive {:rpc, :respond_nexus_task_completed, completed}
    assert {:cancel_operation, %V1.CancelOperationResponse{}} = completed.response.variant
  end

  test "reports Nexus service cancellation errors and supports legacy operation IDs", context do
    Process.put(:nexus_test_owner, self())
    on_exit(fn -> Process.delete(:nexus_test_owner) end)

    request = %V1.Request{
      capabilities: %V1.Request.Capabilities{temporal_failure_responses: true},
      variant:
        {:cancel_operation,
         %V1.CancelOperationRequest{
           service: "test-service",
           operation: "async",
           operation_id: "fail-token"
         }}
    }

    task = %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
    assert {:ok, _} = Nexus.execute(task, context.options)
    assert_receive {:service_cancelled, "async", "fail-token", _context}
    assert_receive {:rpc, :respond_nexus_task_failed, failed}
    assert failed.failure.message =~ "cancellation failed"
  end

  test "converts raised service cancellation callbacks to failed Nexus tasks", context do
    Process.put(:nexus_test_owner, self())
    on_exit(fn -> Process.delete(:nexus_test_owner) end)

    request = %V1.Request{
      capabilities: %V1.Request.Capabilities{temporal_failure_responses: true},
      variant:
        {:cancel_operation,
         %V1.CancelOperationRequest{
           service: "test-service",
           operation: "async",
           operation_token: "raise-token"
         }}
    }

    task = %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
    assert {:ok, _} = Nexus.execute(task, context.options)
    assert_receive {:rpc, :respond_nexus_task_failed, failed}
    assert failed.failure.message =~ "cancellation crashed"
  end

  test "acknowledges cancellation and invokes the configured cancellation handler", context do
    owner = self()
    handler = fn request -> send(owner, {:cancelled, request.operation_token}) end
    options = Keyword.put(context.options, :nexus_cancel_handler, handler)

    request = %V1.Request{
      variant:
        {:cancel_operation,
         %V1.CancelOperationRequest{
           service: "unregistered-service",
           operation: "async",
           operation_token: "operation-token"
         }}
    }

    task = %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}

    assert {:ok, %{operation: :respond_nexus_task_completed}} = Nexus.execute(task, options)
    assert_receive {:cancelled, "operation-token"}
    assert_receive {:rpc, :respond_nexus_task_completed, completed}
    assert {:cancel_operation, %V1.CancelOperationResponse{}} = completed.response.variant
  end

  defp start_task(connection, operation, input, service \\ "test-service") do
    request = %V1.Request{
      endpoint: "endpoint",
      header: %{"header" => "value"},
      capabilities: %V1.Request.Capabilities{temporal_failure_responses: true},
      variant:
        {:start_operation,
         %V1.StartOperationRequest{
           service: service,
           operation: operation,
           request_id: "request-id",
           payload: if(is_nil(input), do: nil, else: Connection.encode_one(connection, input))
         }}
    }

    %WS.PollNexusTaskQueueResponse{task_token: "task-token", request: request}
  end
end
