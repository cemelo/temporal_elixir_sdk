defmodule Temporal.Common.FailureConverter do
  @moduledoc "Converts Elixir exceptions and caught terms to Temporal `Failure` messages."

  alias Temporal.Common.{ConversionContext, Duration}
  alias Temporal.Failure
  alias Temporal.Api.Common.V1.Payloads
  alias Temporal.Api.Failure.V1

  @source "ElixirSDK"

  # Cross-SDK wire constant.
  @encoded_message "Encoded failure"

  @spec to_failure(term(), list(), ConversionContext.t()) :: V1.Failure.t()
  def to_failure(reason, stacktrace \\ [], converter \\ Temporal.Common.DataConverter.ErlangTerm)

  # Forward decoded failures without changing their source, stack trace, or payload encoding.
  def to_failure(%{failure_proto: %V1.Failure{} = proto}, _stacktrace, _converter), do: proto

  def to_failure(%Failure.ApplicationError{} = error, stacktrace, converter) do
    info = %V1.ApplicationFailureInfo{
      type: error.type,
      non_retryable: error.non_retryable,
      details: ConversionContext.encode(converter, error.details),
      next_retry_delay: Duration.to_proto(error.next_retry_delay),
      category: category(error.category)
    }

    failure(error, stacktrace, {:application_failure_info, info}, converter)
  end

  def to_failure(%Failure.CancelledError{} = error, stacktrace, converter) do
    info = %V1.CanceledFailureInfo{details: ConversionContext.encode(converter, error.details)}
    failure(error, stacktrace, {:canceled_failure_info, info}, converter)
  end

  def to_failure(%Failure.TimeoutError{} = error, stacktrace, converter) do
    info = %V1.TimeoutFailureInfo{
      timeout_type: error.timeout_type || :TIMEOUT_TYPE_UNSPECIFIED,
      last_heartbeat_details: ConversionContext.encode(converter, error.last_heartbeat_details)
    }

    failure(error, stacktrace, {:timeout_failure_info, info}, converter)
  end

  def to_failure(%Failure.TerminatedError{} = error, stacktrace, converter) do
    failure(
      error,
      stacktrace,
      {:terminated_failure_info, %V1.TerminatedFailureInfo{identity: error.identity || ""}},
      converter
    )
  end

  def to_failure(%Failure.ServerError{} = error, stacktrace, converter) do
    info = %V1.ServerFailureInfo{non_retryable: error.non_retryable}
    failure(error, stacktrace, {:server_failure_info, info}, converter)
  end

  def to_failure(%Failure.ActivityError{} = error, stacktrace, converter) do
    info = %V1.ActivityFailureInfo{
      scheduled_event_id: error.scheduled_event_id || 0,
      started_event_id: error.started_event_id || 0,
      identity: error.identity || "",
      activity_type: activity_type(error.activity_type),
      activity_id: error.activity_id || "",
      retry_state: error.retry_state || :RETRY_STATE_UNSPECIFIED
    }

    failure(error, stacktrace, {:activity_failure_info, info}, converter)
  end

  def to_failure(%Failure.ChildWorkflowError{} = error, stacktrace, converter) do
    info = %V1.ChildWorkflowExecutionFailureInfo{
      namespace: error.namespace || "",
      workflow_execution: workflow_execution(error),
      workflow_type: workflow_type(error.workflow_type),
      initiated_event_id: error.initiated_event_id || 0,
      started_event_id: error.started_event_id || 0,
      retry_state: error.retry_state || :RETRY_STATE_UNSPECIFIED
    }

    failure(error, stacktrace, {:child_workflow_execution_failure_info, info}, converter)
  end

  def to_failure(%Failure.NexusOperationError{} = error, stacktrace, converter) do
    info = %V1.NexusOperationFailureInfo{
      scheduled_event_id: error.scheduled_event_id || 0,
      endpoint: error.endpoint || "",
      service: error.service || "",
      operation: error.operation || "",
      operation_token: error.operation_token || ""
    }

    failure(error, stacktrace, {:nexus_operation_execution_failure_info, info}, converter)
  end

  def to_failure(%Failure.NexusHandlerError{} = error, stacktrace, converter) do
    info = %V1.NexusHandlerFailureInfo{
      type: error.type || "INTERNAL",
      retry_behavior: Failure.NexusHandlerError.retry_behavior(error)
    }

    failure(error, stacktrace, {:nexus_handler_failure_info, info}, converter)
  end

  def to_failure(%Failure.ResetWorkflowError{} = error, stacktrace, converter) do
    info = %V1.ResetWorkflowFailureInfo{
      last_heartbeat_details:
        ConversionContext.encode(converter, List.wrap(error.last_heartbeat_details))
    }

    failure(error, stacktrace, {:reset_workflow_failure_info, info}, converter)
  end

  # Keep this catch-all after every specific failure type.
  def to_failure(%_{} = error, stacktrace, converter) do
    info = %V1.ApplicationFailureInfo{
      type: error.__struct__ |> inspect(),
      non_retryable: false,
      details: ConversionContext.encode(converter, [])
    }

    failure(error, stacktrace, {:application_failure_info, info}, converter)
  end

  def to_failure(reason, stacktrace, converter) do
    type =
      cond do
        is_atom(reason) -> "Atom"
        is_binary(reason) -> "Binary"
        is_tuple(reason) -> "Tuple"
        true -> "ErlangTerm"
      end

    error = %Failure.ApplicationError{
      message: Exception.format_banner(:error, reason),
      type: type
    }

    to_failure(error, stacktrace, converter)
  end

  defp category(nil), do: :APPLICATION_ERROR_CATEGORY_UNSPECIFIED
  defp category(:benign), do: :APPLICATION_ERROR_CATEGORY_BENIGN
  defp category(value) when is_atom(value), do: value

  defp stack_trace(%V1.Failure{stack_trace: trace}) when trace in [nil, ""], do: nil
  defp stack_trace(%V1.Failure{stack_trace: trace}), do: trace

  # Avoid serializing `Exception.format_stacktrace([])` as a blank line.
  defp format_stacktrace([]), do: ""
  defp format_stacktrace(nil), do: ""
  defp format_stacktrace(stacktrace), do: Exception.format_stacktrace(stacktrace)

  defp activity_type(nil), do: nil

  defp activity_type(name),
    do: %Temporal.Api.Common.V1.ActivityType{name: to_string(name)}

  defp workflow_type(nil), do: nil

  defp workflow_type(name),
    do: %Temporal.Api.Common.V1.WorkflowType{name: to_string(name)}

  defp workflow_execution(%{workflow_id: nil, run_id: nil}), do: nil

  defp workflow_execution(error),
    do: %Temporal.Api.Common.V1.WorkflowExecution{
      workflow_id: error.workflow_id || "",
      run_id: error.run_id || ""
    }

  @spec from_failure(nil | V1.Failure.t(), ConversionContext.t()) :: nil | Exception.t()
  def from_failure(failure, converter \\ Temporal.Common.DataConverter.ErlangTerm)
  def from_failure(nil, _converter), do: nil

  def from_failure(%V1.Failure{} = original, converter) do
    error =
      original
      |> decode_attributes(converter)
      |> decode_failure(converter)

    if Map.has_key?(error, :failure_proto),
      do: %{error | failure_proto: original},
      else: error
  end

  defp decode_failure(%V1.Failure{} = failure, converter) do
    cause = from_failure(failure.cause, converter)

    case failure.failure_info do
      {:application_failure_info, info} ->
        %Failure.ApplicationError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          type: info.type,
          non_retryable: info.non_retryable,
          details: ConversionContext.decode(converter, info.details),
          next_retry_delay:
            if(is_nil(info.next_retry_delay),
              do: nil,
              else: Duration.to_milliseconds(info.next_retry_delay)
            ),
          category:
            if(info.category == :APPLICATION_ERROR_CATEGORY_BENIGN, do: :benign, else: nil),
          cause: cause
        }

      {:canceled_failure_info, info} ->
        %Failure.CancelledError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          details: ConversionContext.decode(converter, info.details),
          cause: cause
        }

      {:timeout_failure_info, info} ->
        %Failure.TimeoutError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          timeout_type: info.timeout_type,
          last_heartbeat_details:
            ConversionContext.decode(converter, info.last_heartbeat_details),
          cause: cause
        }

      {:terminated_failure_info, info} ->
        %Failure.TerminatedError{message: failure.message, identity: info.identity, cause: cause}

      {:server_failure_info, info} ->
        %Failure.ServerError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          non_retryable: info.non_retryable,
          cause: cause
        }

      {:activity_failure_info, info} ->
        %Failure.ActivityError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          activity_id: info.activity_id,
          activity_type: info.activity_type && info.activity_type.name,
          identity: info.identity,
          retry_state: info.retry_state,
          scheduled_event_id: info.scheduled_event_id,
          started_event_id: info.started_event_id,
          cause: cause
        }

      {:child_workflow_execution_failure_info, info} ->
        execution = info.workflow_execution || %{}

        %Failure.ChildWorkflowError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          namespace: info.namespace,
          workflow_id: Map.get(execution, :workflow_id),
          run_id: Map.get(execution, :run_id),
          workflow_type: info.workflow_type && info.workflow_type.name,
          retry_state: info.retry_state,
          initiated_event_id: info.initiated_event_id,
          started_event_id: info.started_event_id,
          cause: cause
        }

      {:nexus_operation_execution_failure_info, info} ->
        %Failure.NexusOperationError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          endpoint: info.endpoint,
          service: info.service,
          operation: info.operation,
          operation_token: info.operation_token,
          scheduled_event_id: info.scheduled_event_id,
          cause: cause
        }

      {:nexus_handler_failure_info, info} ->
        %Failure.NexusHandlerError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          type: info.type,
          retry_behavior: info.retry_behavior,
          cause: cause
        }

      {:reset_workflow_failure_info, info} ->
        %Failure.ResetWorkflowError{
          message: failure.message,
          stack_trace: stack_trace(failure),
          last_heartbeat_details:
            ConversionContext.decode(converter, info.last_heartbeat_details),
          cause: cause
        }

      _ ->
        %Failure.ApplicationError{message: failure.message, type: "UnknownFailure", cause: cause}
    end
  end

  defp failure(error, stacktrace, info, converter) do
    message = Exception.message(error)
    stack_trace = format_stacktrace(stacktrace)

    base = %V1.Failure{
      message: message,
      source: @source,
      stack_trace: stack_trace,
      cause: cause(error, converter),
      failure_info: info
    }

    encode_common_attributes? =
      case converter do
        %{encode_common_attributes: value} when is_boolean(value) ->
          value

        _ ->
          Application.get_env(:temporal_common, :encode_common_attributes, false)
      end

    if encode_common_attributes? do
      %Payloads{payloads: [payload]} =
        ConversionContext.encode(converter, [
          %{"message" => message, "stack_trace" => stack_trace}
        ])

      %{base | message: @encoded_message, stack_trace: "", encoded_attributes: payload}
    else
      base
    end
  end

  defp decode_attributes(%V1.Failure{encoded_attributes: nil} = failure, _converter), do: failure

  defp decode_attributes(%V1.Failure{encoded_attributes: payload} = failure, converter) do
    case ConversionContext.decode(converter, %Payloads{payloads: [payload]}) do
      [%{"message" => message} = attributes] ->
        %{
          failure
          | message: message,
            stack_trace: Map.get(attributes, "stack_trace", failure.stack_trace)
        }

      _other ->
        failure
    end
  rescue
    # Historical failures may use an unavailable codec.
    _error -> failure
  end

  defp cause(%{cause: nil}, _converter), do: nil
  defp cause(%{cause: cause}, converter), do: to_failure(cause, [], converter)
  defp cause(_, _converter), do: nil
end
