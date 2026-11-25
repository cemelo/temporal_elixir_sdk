defmodule Temporal.Worker.Executor.Nexus do
  @moduledoc false

  alias Temporal.Common.FailureConverter
  alias Temporal.Failure

  alias Temporal.Common.Metrics, as: CommonMetrics
  alias Temporal.Common.Telemetry
  alias Temporal.Worker.{Metrics, RPC}
  alias Temporal.Api.Nexus.V1
  alias Temporal.Api.Failure.V1, as: FailureV1
  alias Temporal.Api.Workflowservice.V1, as: WS

  @temporal_failure_type "temporal.api.failure.v1.Failure"

  @operation_error_type "OperationError"

  def execute(task, options) do
    connection = Keyword.fetch!(options, :connection)

    Telemetry.span(
      [:nexus, :task],
      nexus_metadata(task, connection, options),
      fn -> dispatch(task, connection, options) end,
      &nexus_result_metadata/1
    )
  end

  defp dispatch(task, connection, options) do
    result =
      case nexus_request(task) do
        {:start, request, envelope} ->
          execute_start(task, request, envelope, connection, options)

        {:cancel, request, envelope} ->
          execute_cancel(task, request, envelope, connection, options)

        {:error, reason} ->
          fail(task, reason, connection, options)
      end

    report_schedule_to_start(task, connection, options)
    result
  end

  defp nexus_metadata(_task, connection, options) do
    %{
      temporal_namespace: Keyword.get(options, :namespace, connection.namespace),
      temporal_task_queue: Keyword.fetch!(options, :task_queue)
    }
  end

  defp nexus_result_metadata(result) do
    case result do
      {:ok, _response} ->
        %{outcome: :ok, failure_reason: nil}

      {:error, reason} ->
        %{outcome: :failed, failure_reason: CommonMetrics.failure_reason(reason)}

      _other ->
        %{outcome: :ok, failure_reason: nil}
    end
  end

  defp report_schedule_to_start(task, connection, options) do
    case Metrics.elapsed_native(scheduled_time(task), started_time(task)) do
      nil ->
        :ok

      elapsed ->
        tags =
          task
          |> nexus_metadata(connection, options)
          |> Map.put(:task_type, :nexus)

        Metrics.schedule_to_start(tags, elapsed)
    end
  end

  defp scheduled_time(%{request: %{scheduled_time: %{} = time}}), do: time
  defp scheduled_time(_task), do: nil

  defp started_time(_task) do
    now = System.os_time(:nanosecond)
    %{seconds: div(now, 1_000_000_000), nanos: rem(now, 1_000_000_000)}
  end

  defp execute_start(task, request, envelope, connection, options) do
    service = Map.get(request, :service, "")

    case Map.fetch(Keyword.fetch!(options, :nexus), service) do
      {:ok, module} ->
        context = nexus_context(request, envelope, connection, options)

        # From here on `connection` converts this operation's own payloads, so it names the
        # operation. The client handed to the handler above does not: what a handler starts
        # with it is not a Nexus payload.
        connection = operation_connection(connection, envelope, request)

        input = decode_nexus_input(connection, request)

        {outcome, links} =
          Temporal.Nexus.Context.collect_outbound_links(fn ->
            intercept(
              :execute_nexus_operation,
              %{
                module: module,
                operation: request.operation,
                service: service,
                args: input,
                info: context
              },
              connection,
              options,
              fn i -> i.module.execute(i.operation, i.args, i.info) end
            )
          end)

        case outcome do
          {:ok, result} ->
            complete(task, result, links, connection, options)

          {:async, token} ->
            complete_async(task, token, links, connection, options)

          # A failed *operation* is terminal for the caller. A failed *task* is the handler itself
          # misbehaving and the server retries it. Collapsing the two would make every
          # `{:error, reason}` retry forever instead of failing the caller's operation.
          {:operation_error, reason} ->
            fail_operation(task, reason, :failed, connection, options)

          {:operation_cancelled, reason} ->
            fail_operation(task, reason, :canceled, connection, options)

          {:error, reason} ->
            fail(task, reason, connection, options)

          result ->
            complete(task, result, links, connection, options)
        end

      :error ->
        fail(
          task,
          {:not_found, "no Nexus service registered for #{service}"},
          connection,
          options
        )
    end
  rescue
    error -> fail(task, error, connection, options)
  end

  defp execute_cancel(task, request, envelope, connection, options) do
    service = Map.get(request, :service, "")
    module = Map.get(Keyword.fetch!(options, :nexus), service)
    context = nexus_context(request, envelope, connection, options)

    result =
      cond do
        module && function_exported?(module, :cancel, 3) ->
          intercept(
            :cancel_nexus_operation,
            %{
              module: module,
              operation: request.operation,
              service: service,
              operation_token: operation_token(request),
              info: context
            },
            connection,
            options,
            fn i -> i.module.cancel(i.operation, i.operation_token, i.info) end
          )

        handler = Keyword.get(options, :nexus_cancel_handler) ->
          handler.(request)

        is_nil(module) ->
          {:error, {:not_found, "no Nexus service registered for #{service}"}}

        true ->
          {:error,
           {:not_implemented,
            "Nexus service #{inspect(module)} does not implement cancel/3, so operation " <>
              "#{Map.get(request, :operation, "")} cannot be cancelled"}}
      end

    case result do
      {:error, reason} ->
        fail(task, reason, connection, options)

      _other ->
        response = %V1.Response{variant: {:cancel_operation, %V1.CancelOperationResponse{}}}
        respond_completed(task, response, connection, options)
    end
  rescue
    error -> fail(task, error, connection, options)
  end

  # Nexus protobufs have evolved across server versions. These helpers intentionally use
  # structural access so the worker remains source-compatible with adjacent API releases.
  defp nexus_request(%{request: %V1.Request{variant: {:start_operation, request}} = envelope}),
    do: {:start, request, envelope}

  defp nexus_request(%{request: %V1.Request{variant: {:cancel_operation, request}} = envelope}),
    do: {:cancel, request, envelope}

  defp nexus_request(_), do: {:error, {:not_implemented, "unsupported Nexus task request"}}

  defp complete(task, result, links, connection, options) do
    start_response = %V1.StartOperationResponse{
      variant:
        {:sync_success,
         %V1.StartOperationResponse.Sync{
           payload: Temporal.Client.Connection.encode_one(connection, result),
           links: links
         }}
    }

    respond_completed(
      task,
      %V1.Response{variant: {:start_operation, start_response}},
      connection,
      options
    )
  end

  defp complete_async(task, token, links, connection, options) do
    start_response = %V1.StartOperationResponse{
      variant:
        {:async_success,
         %V1.StartOperationResponse.Async{
           operation_id: token,
           operation_token: token,
           links: links
         }}
    }

    respond_completed(
      task,
      %V1.Response{variant: {:start_operation, start_response}},
      connection,
      options
    )
  end

  defp respond_completed(task, response, connection, options) do
    request = %WS.RespondNexusTaskCompletedRequest{
      task_token: task.task_token,
      response: response,
      identity: connection.identity,
      namespace: Keyword.get(options, :namespace, connection.namespace)
    }

    RPC.respond(connection, :respond_nexus_task_completed, request, options)
  end

  # Terminal failure of the operation: reported on the *completed* response so the caller Workflow
  # observes a `NexusOperationError` rather than the server retrying the handler.
  defp fail_operation(task, reason, state, connection, options) do
    failure = FailureConverter.to_failure(operation_error(reason, state), [], connection)

    variant =
      if temporal_failure_responses?(task) do
        {:failure, failure}
      else
        {:operation_error,
         %V1.UnsuccessfulOperationError{
           operation_state: Atom.to_string(state),
           failure: nexus_failure(failure)
         }}
      end

    request = %WS.RespondNexusTaskCompletedRequest{
      task_token: task.task_token,
      response: %V1.Response{
        variant: {:start_operation, %V1.StartOperationResponse{variant: variant}}
      },
      identity: connection.identity,
      namespace: Keyword.get(options, :namespace, connection.namespace)
    }

    RPC.respond(connection, :respond_nexus_task_completed, request, options)
  end

  defp operation_error(reason, :canceled) do
    %Failure.CancelledError{message: failure_message(reason), cause: exception_cause(reason)}
  end

  defp operation_error(reason, _failed) do
    %Failure.ApplicationError{
      message: failure_message(reason),
      type: @operation_error_type,
      non_retryable: true,
      cause: exception_cause(reason)
    }
  end

  defp exception_cause(reason) when is_exception(reason), do: reason
  defp exception_cause(_reason), do: nil

  # Handler failure: the handler could not process the task at all. The failure carries
  # `NexusHandlerFailureInfo`, whose `type` and `retry_behavior` tell the server whether retrying
  defp fail(task, reason, connection, options) do
    error = handler_error(reason)
    failure = FailureConverter.to_failure(error, [], connection)

    request =
      if temporal_failure_responses?(task) do
        %WS.RespondNexusTaskFailedRequest{
          task_token: task.task_token,
          failure: failure,
          identity: connection.identity,
          namespace: Keyword.get(options, :namespace, connection.namespace)
        }
      else
        %WS.RespondNexusTaskFailedRequest{
          task_token: task.task_token,
          error: %V1.HandlerError{
            error_type: error.type || "INTERNAL",
            failure: nexus_failure(failure),
            retry_behavior: Failure.NexusHandlerError.retry_behavior(error)
          },
          identity: connection.identity,
          namespace: Keyword.get(options, :namespace, connection.namespace)
        }
      end

    RPC.respond(connection, :respond_nexus_task_failed, request, options)
  end

  defp temporal_failure_responses?(task) do
    case Map.get(task, :request) do
      %V1.Request{capabilities: %V1.Request.Capabilities{temporal_failure_responses: enabled}} ->
        enabled == true

      _absent ->
        false
    end
  end

  defp nexus_failure(%FailureV1.Failure{} = failure) do
    case Protobuf.JSON.encode(%{failure | message: ""}) do
      {:ok, details} ->
        %V1.Failure{
          message: failure.message || "",
          stack_trace: failure.stack_trace || "",
          metadata: %{"type" => @temporal_failure_type},
          details: details
        }

      {:error, _reason} ->
        %V1.Failure{
          message: failure.message || "",
          stack_trace: failure.stack_trace || ""
        }
    end
  end

  defp failure_message(%{__struct__: _} = reason) do
    if is_exception(reason), do: Exception.message(reason), else: inspect(reason)
  end

  defp failure_message(reason) when is_binary(reason), do: reason
  defp failure_message(reason), do: inspect(reason)

  defp handler_error(%Failure.NexusHandlerError{} = error), do: error

  defp handler_error(%Failure.ApplicationError{non_retryable: true} = error) do
    %Failure.NexusHandlerError{
      message: "handler failed with non-retryable application error",
      type: "INTERNAL",
      retry_behavior: :non_retryable,
      cause: error
    }
  end

  defp handler_error(%ArgumentError{} = error),
    do: %Failure.NexusHandlerError{message: Exception.message(error), type: "BAD_REQUEST"}

  defp handler_error({:bad_request, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "BAD_REQUEST"}

  defp handler_error({:not_found, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "NOT_FOUND"}

  defp handler_error({:not_implemented, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "NOT_IMPLEMENTED"}

  defp handler_error({:resource_exhausted, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "RESOURCE_EXHAUSTED"}

  defp handler_error({:unavailable, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "UNAVAILABLE"}

  defp handler_error({:unauthorized, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "UNAUTHORIZED"}

  defp handler_error({:unauthenticated, reason}),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "UNAUTHENTICATED"}

  defp handler_error({:unknown_operation, operation}),
    do: %Failure.NexusHandlerError{
      message: "no Nexus operation registered for #{failure_message(operation)}",
      type: "NOT_FOUND"
    }

  defp handler_error(:invalid_token),
    do: %Failure.NexusHandlerError{message: "invalid operation token", type: "BAD_REQUEST"}

  defp handler_error({:unsupported_token_version, version}),
    do: %Failure.NexusHandlerError{
      message: "invalid operation token: unsupported version #{inspect(version)}",
      type: "BAD_REQUEST"
    }

  defp handler_error(%GRPC.RPCError{} = error) do
    {type, retry_behavior} = grpc_handler_error(error.status)

    %Failure.NexusHandlerError{
      message: Exception.message(error),
      type: type,
      retry_behavior: retry_behavior,
      cause: error
    }
  end

  defp handler_error(reason),
    do: %Failure.NexusHandlerError{message: failure_message(reason), type: "INTERNAL"}

  defp grpc_handler_error(3), do: {"BAD_REQUEST", nil}
  defp grpc_handler_error(4), do: {"UPSTREAM_TIMEOUT", nil}
  defp grpc_handler_error(5), do: {"NOT_FOUND", nil}
  defp grpc_handler_error(8), do: {"RESOURCE_EXHAUSTED", nil}
  defp grpc_handler_error(12), do: {"NOT_IMPLEMENTED", nil}
  defp grpc_handler_error(status) when status in [10, 14], do: {"UNAVAILABLE", nil}

  defp grpc_handler_error(status) when status in [6, 9, 11], do: {"INTERNAL", :non_retryable}

  defp grpc_handler_error(_other), do: {"INTERNAL", nil}

  defp intercept(operation, input, connection, options, terminal) do
    interceptors = connection.interceptors ++ Keyword.get(options, :interceptors, [])
    Temporal.Common.Interceptor.call(interceptors, operation, input, terminal)
  end

  defp nexus_context(request, envelope, connection, options) do
    %Temporal.Nexus.Context{
      client: %Temporal.Client{connection: connection},
      namespace: Keyword.get(options, :namespace, connection.namespace),
      task_queue: Keyword.fetch!(options, :task_queue),
      endpoint: envelope.endpoint,
      service: Map.get(request, :service, ""),
      operation: Map.get(request, :operation, ""),
      request_id: Map.get(request, :request_id),
      headers: envelope.header,
      callback: Map.get(request, :callback),
      callback_headers: Map.get(request, :callback_header, %{}),
      links: Map.get(request, :links, []),
      scheduled_time: envelope.scheduled_time,
      capabilities: envelope.capabilities
    }
  end

  defp operation_token(request) do
    case Map.get(request, :operation_token) do
      token when token in [nil, ""] -> Map.get(request, :operation_id, "")
      token -> token
    end
  end

  # A caller encodes a Nexus operation's input under the operation's endpoint, service and name,
  # so a codec can pick a key per endpoint. The handler has to name the same three to read it,
  # and to write a result the caller can read.
  defp operation_connection(connection, envelope, request) do
    Temporal.Client.Connection.with_serialization_context(connection,
      nexus_endpoint: presence(Map.get(envelope, :endpoint)),
      nexus_service: presence(Map.get(request, :service)),
      nexus_operation: presence(Map.get(request, :operation))
    )
  end

  defp presence(value) when value in [nil, ""], do: nil
  defp presence(value), do: value

  defp decode_nexus_input(connection, request) do
    case Map.get(request, :payload) do
      nil ->
        nil

      payload ->
        # The server addresses some operations itself, with one of its own messages as the input
        # — a completion notification, for one. Those are opened here, not by the data converter.
        if Temporal.Nexus.Completion.system_payload?(payload) do
          case Temporal.Nexus.Completion.decode(payload, connection) do
            {:ok, completion} ->
              completion

            {:error, message_type} ->
              raise Temporal.Failure.NexusHandlerError,
                type: "INTERNAL",
                retry_behavior: :retryable,
                message: "unsupported system Nexus request type: #{inspect(message_type)}"
          end
        else
          Temporal.Client.Connection.decode_one(connection, payload)
        end
    end
  end
end
