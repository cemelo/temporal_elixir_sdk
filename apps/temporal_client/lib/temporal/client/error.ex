defmodule Temporal.Client.Error.ServiceError do
  @moduledoc """
  A Temporal service call failed in a way this SDK does not model more precisely.

  `cause` is the original `%GRPC.RPCError{}` and `status` its numeric gRPC status, so a caller who
  needs the transport detail still has it.
  """
  defexception message: "temporal service call failed", status: nil, cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.WorkflowNotFoundError do
  @moduledoc "The addressed Workflow Execution is not known to the server."
  defexception message: "workflow execution not found",
               workflow_id: nil,
               run_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.WorkflowExecutionAlreadyStartedError do
  @moduledoc """
  Starting a Workflow failed because one with the same id is already running.

  `run_id` is the *existing* execution's run, when the server reported it in
  `WorkflowExecutionAlreadyStartedFailure`. It is what lets a caller attach to the winner of a
  start race instead of only learning that it lost.
  """
  defexception message: "workflow execution already started",
               workflow_id: nil,
               workflow_type: nil,
               run_id: nil,
               start_request_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.NamespaceNotFoundError do
  @moduledoc """
  The Namespace the request addressed does not exist.

  Only the server can tell this apart from "the Workflow does not exist": both are `NOT_FOUND`, and
  the distinction lives in the `grpc-status-details-bin` trailer.
  """
  defexception message: "namespace not found", namespace: nil, status: nil, cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.QueryRejectedError do
  @moduledoc """
  The server refused to run a Query because the Workflow was in a rejected status.

  `status` is the Workflow Execution status that triggered the rejection, not a gRPC status — a
  rejected Query is a successful RPC.
  """
  defexception message: "query rejected", status: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.QueryNotRegisteredError do
  @moduledoc """
  A Query failed validation, most commonly because no handler is registered for its name.

  The server reports this as `INVALID_ARGUMENT`, which is otherwise indistinguishable from a
  malformed request.
  """
  defexception message: "query not registered", query_type: nil, status: nil, cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.ScheduleNotFoundError do
  @moduledoc "The addressed Schedule does not exist, or has been deleted."
  defexception message: "schedule not found", schedule_id: nil, status: nil, cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.ScheduleAlreadyRunningError do
  @moduledoc "Creating a Schedule failed because a running Schedule already has that id."
  defexception message: "schedule already running", schedule_id: nil, status: nil, cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.ActivityNotFoundError do
  @moduledoc """
  The addressed Activity Execution is not known to the server.

  Raised for both standalone Activities and the async-completion paths: an Activity that already
  completed, timed out, or was cancelled is indistinguishable from one that never existed.
  """
  defexception message: "activity execution not found",
               activity_id: nil,
               run_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.ActivityExecutionAlreadyStartedError do
  @moduledoc "Starting a standalone Activity failed because its id is already in use."
  defexception message: "activity execution already started",
               activity_id: nil,
               run_id: nil,
               start_request_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.NexusOperationNotFoundError do
  @moduledoc "The addressed Nexus Operation Execution is not known to the server."
  defexception message: "nexus operation execution not found",
               operation_id: nil,
               run_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error.NexusOperationAlreadyStartedError do
  @moduledoc "Starting a Nexus Operation failed because its id is already in use."
  defexception message: "nexus operation execution already started",
               operation_id: nil,
               run_id: nil,
               start_request_id: nil,
               status: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Client.Error do
  @moduledoc """
  Typed errors for the client boundary, and the mapping from gRPC failures onto them.

  ## Why a `Temporal.Client.Error.*` namespace

  `Temporal.Failure.*` models the *Temporal Failure protocol* — values that cross the wire as
  `temporal.api.failure.v1.Failure` and round-trip through `Temporal.Common.FailureConverter`.
  Nothing here does: these describe an RPC that the service refused, and they are never serialised.
  Keeping them apart is what stops someone from reasonably expecting
  `FailureConverter.to_failure/3` to accept a `ScheduleNotFoundError`. The one addition made to
  `Temporal.Failure.*` for this work — `WorkflowUpdateFailedError` — belongs there precisely
  because it *does* wrap a converted Failure.

  ## Backward compatibility

  Mapping is always on rather than opt-in, because an error type nobody enables is an error type
  nobody can pattern-match, and the whole point is that `{:error, %GRPC.RPCError{status: 5}}` tells
  a caller nothing about *what* was not found. Every mapped struct keeps the original
  `%GRPC.RPCError{}` in `:cause` and its numeric status in `:status`, so code that inspected the
  transport error still can — `error.cause` is the value that used to be returned. `grpc_status/1`
  digs that status out of either shape, which is how the SDK's own long-poll retry predicates
  survived the change unmodified in behaviour.

  Only the high-level clients map — every one of them, including `Temporal.Client.Batch`,
  `Temporal.Client.TaskQueue`, `Temporal.Client.Operator`, and `Temporal.Client.Deployment`, which
  are reachable from `Temporal.Client.batch/1`, `.task_queue/1`, `.operator/1`, and `.deployment/1`
  and used to call `Temporal.Client.Service.rpc/5` bare. Their `:kind` has no `NOT_FOUND` shape of
  its own, so they map onto `ServiceError` by status while still picking up the server's structured
  details — `NamespaceNotFoundFailure` above all, which is the failure an Operator or Deployment
  call is most likely to produce.

  `Temporal.Client.Service.rpc/5` — the escape hatch for unmodelled RPCs — still answers raw
  `%GRPC.RPCError{}`, since it has no operation semantics to map against.

  ## `grpc-status-details-bin`

  A Temporal server puts structured error details in the `grpc-status-details-bin` trailer, which
  `GRPC.RPCError` already decodes into `:details` as `Google.Protobuf.Any` values. Those details are
  consulted *before* the status code, because they are strictly more specific: `NOT_FOUND` alone
  cannot say whether the Namespace or the Workflow was missing.

  `MultiOperationExecutionFailure` — how an Update-with-Start reports failure — is unwrapped to the
  operation that actually failed. Its other entries carry `MultiOperationExecutionAborted`, meaning
  "this operation was abandoned because a sibling failed"; reporting one of those would name the
  wrong operation, so they are skipped along with any `OK` status.
  """

  alias Temporal.Api.Errordetails.V1, as: ErrorDetails

  alias Temporal.Client.Error.{
    ActivityExecutionAlreadyStartedError,
    ActivityNotFoundError,
    NamespaceNotFoundError,
    NexusOperationAlreadyStartedError,
    NexusOperationNotFoundError,
    QueryNotRegisteredError,
    ScheduleAlreadyRunningError,
    ScheduleNotFoundError,
    ServiceError,
    WorkflowExecutionAlreadyStartedError,
    WorkflowNotFoundError
  }

  @invalid_argument 3
  @not_found 5
  @already_exists 6

  @type_prefix "type.googleapis.com/"

  @doc """
  Maps a failed RPC result onto a typed error.

  `context` names the operation so the same gRPC status can mean different things: `:kind` is one
  of `:workflow`, `:query`, `:schedule`, `:activity`, or `:nexus`, and the remaining keys
  (`:workflow_id`, `:run_id`, `:workflow_type`, `:schedule_id`, `:activity_id`, `:operation_id`,
  `:message`) fill in whatever the server did not report.

  Anything that is not a `%GRPC.RPCError{}` passes through untouched. Locally produced results —
  a decoded Workflow failure, a `{:unknown_close_event, event}` tuple — are already as typed as
  they are going to get, and re-wrapping them would lose that.
  """
  @spec from_rpc(term(), keyword()) :: term()
  def from_rpc(reason, context \\ [])

  def from_rpc(%GRPC.RPCError{} = error, context), do: translate(error, context, true)

  def from_rpc(reason, _context), do: reason

  @doc """
  Applies `from_rpc/2` to the error half of an RPC result.

  The shape every high-level client call site needs, so none of them has to spell out the `case`.
  """
  @spec map(term(), keyword()) :: term()
  def map({:error, reason}, context), do: {:error, from_rpc(reason, context)}
  def map(result, _context), do: result

  @doc """
  The numeric gRPC status behind `error`, or `nil`.

  Follows `:cause` so a typed error answers the same status its underlying `%GRPC.RPCError{}` did.
  Retry predicates use this rather than matching `%GRPC.RPCError{}` directly, which is what lets
  mapping happen at the RPC boundary without turning every retryable long-poll failure into a
  terminal one.
  """
  @spec grpc_status(term()) :: integer() | nil
  def grpc_status(%GRPC.RPCError{status: status}), do: status
  def grpc_status(%{cause: %{} = cause}), do: grpc_status(cause)
  def grpc_status(_error), do: nil

  defp translate(%GRPC.RPCError{} = error, context, unwrap_multi?) do
    error.details
    |> List.wrap()
    |> Enum.find_value(&from_detail(&1, error, context, unwrap_multi?))
    |> Kernel.||(from_status(error, context))
  end

  defp from_detail(%Google.Protobuf.Any{type_url: url, value: value}, error, context, unwrap?)
       when is_binary(value) do
    kind = Keyword.get(context, :kind)

    case trim_type_url(url) do
      "temporal.api.errordetails.v1.NamespaceNotFoundFailure" ->
        namespace = ErrorDetails.NamespaceNotFoundFailure.decode(value).namespace

        %NamespaceNotFoundError{
          message: "namespace not found: #{inspect(namespace)}",
          namespace: namespace,
          status: error.status,
          cause: error
        }

      "temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure"
      when kind == :schedule ->
        nil

      "temporal.api.errordetails.v1.WorkflowExecutionAlreadyStartedFailure" ->
        details = ErrorDetails.WorkflowExecutionAlreadyStartedFailure.decode(value)

        %WorkflowExecutionAlreadyStartedError{
          message: message(error, "workflow execution already started"),
          workflow_id: Keyword.get(context, :workflow_id),
          workflow_type: Keyword.get(context, :workflow_type),
          run_id: presence(details.run_id),
          start_request_id: presence(details.start_request_id),
          status: error.status,
          cause: error
        }

      "temporal.api.errordetails.v1.ActivityExecutionAlreadyStartedFailure" ->
        details = ErrorDetails.ActivityExecutionAlreadyStartedFailure.decode(value)

        %ActivityExecutionAlreadyStartedError{
          message: message(error, "activity execution already started"),
          activity_id: Keyword.get(context, :activity_id),
          run_id: presence(details.run_id),
          start_request_id: presence(details.start_request_id),
          status: error.status,
          cause: error
        }

      "temporal.api.errordetails.v1.NexusOperationExecutionAlreadyStartedFailure" ->
        details = ErrorDetails.NexusOperationExecutionAlreadyStartedFailure.decode(value)

        %NexusOperationAlreadyStartedError{
          message: message(error, "nexus operation execution already started"),
          operation_id: Keyword.get(context, :operation_id),
          run_id: presence(details.run_id),
          start_request_id: presence(details.start_request_id),
          status: error.status,
          cause: error
        }

      "temporal.api.errordetails.v1.MultiOperationExecutionFailure" when unwrap? ->
        unwrap_multi_operation(value, error, context)

      _other ->
        nil
    end
  rescue
    _decode_error -> nil
  end

  defp from_detail(_detail, _error, _context, _unwrap?), do: nil

  defp unwrap_multi_operation(value, error, context) do
    %{statuses: statuses} = ErrorDetails.MultiOperationExecutionFailure.decode(value)

    Enum.find_value(statuses, fn status ->
      detail = List.first(List.wrap(status.details))

      unless status.code == 0 or aborted?(detail) do
        translate(
          %GRPC.RPCError{
            status: status.code,
            message: presence(status.message) || error.message,
            details: status.details
          },
          context,
          false
        )
      end
    end)
  end

  defp aborted?(%Google.Protobuf.Any{type_url: url}),
    do: trim_type_url(url) == "temporal.api.failure.v1.MultiOperationExecutionAborted"

  defp aborted?(_detail), do: false

  defp from_status(%GRPC.RPCError{status: @not_found} = error, context) do
    case Keyword.get(context, :kind) do
      kind when kind in [:workflow, :query] ->
        %WorkflowNotFoundError{
          message: message(error, "workflow execution not found"),
          workflow_id: Keyword.get(context, :workflow_id),
          run_id: presence(Keyword.get(context, :run_id)),
          status: error.status,
          cause: error
        }

      :schedule ->
        %ScheduleNotFoundError{
          message: message(error, "schedule not found"),
          schedule_id: Keyword.get(context, :schedule_id),
          status: error.status,
          cause: error
        }

      :activity ->
        %ActivityNotFoundError{
          message: message(error, "activity execution not found"),
          activity_id: Keyword.get(context, :activity_id),
          run_id: presence(Keyword.get(context, :run_id)),
          status: error.status,
          cause: error
        }

      :nexus ->
        %NexusOperationNotFoundError{
          message: message(error, "nexus operation execution not found"),
          operation_id: Keyword.get(context, :operation_id),
          run_id: presence(Keyword.get(context, :run_id)),
          status: error.status,
          cause: error
        }

      _unknown ->
        service_error(error, context)
    end
  end

  defp from_status(%GRPC.RPCError{status: @already_exists} = error, context) do
    case Keyword.get(context, :kind) do
      :workflow ->
        %WorkflowExecutionAlreadyStartedError{
          message: message(error, "workflow execution already started"),
          workflow_id: Keyword.get(context, :workflow_id),
          workflow_type: Keyword.get(context, :workflow_type),
          status: error.status,
          cause: error
        }

      :schedule ->
        %ScheduleAlreadyRunningError{
          message: message(error, "schedule already running"),
          schedule_id: Keyword.get(context, :schedule_id),
          status: error.status,
          cause: error
        }

      :activity ->
        %ActivityExecutionAlreadyStartedError{
          message: message(error, "activity execution already started"),
          activity_id: Keyword.get(context, :activity_id),
          status: error.status,
          cause: error
        }

      :nexus ->
        %NexusOperationAlreadyStartedError{
          message: message(error, "nexus operation execution already started"),
          operation_id: Keyword.get(context, :operation_id),
          status: error.status,
          cause: error
        }

      _unknown ->
        service_error(error, context)
    end
  end

  defp from_status(%GRPC.RPCError{status: @invalid_argument} = error, context) do
    if Keyword.get(context, :kind) == :query do
      %QueryNotRegisteredError{
        message: message(error, "query not registered"),
        query_type: Keyword.get(context, :query_type),
        status: error.status,
        cause: error
      }
    else
      service_error(error, context)
    end
  end

  defp from_status(error, context), do: service_error(error, context)

  defp service_error(error, context) do
    %ServiceError{
      message: Keyword.get(context, :message) || message(error, "temporal service call failed"),
      status: error.status,
      cause: error
    }
  end

  defp message(%GRPC.RPCError{message: message}, _default)
       when is_binary(message) and message != "",
       do: message

  defp message(_error, default), do: default

  defp trim_type_url(@type_prefix <> type), do: type
  defp trim_type_url(type) when is_binary(type), do: type
  defp trim_type_url(_type), do: ""

  defp presence(nil), do: nil
  defp presence(""), do: nil
  defp presence(value), do: value
end
