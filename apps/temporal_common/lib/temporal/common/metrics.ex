defmodule Temporal.Common.Metrics do
  @moduledoc """
  The closed vocabularies the standard `temporal_*` metric set is allowed to use as tags.

  A metric tag becomes a time series. Anything unbounded — a Workflow ID, a run ID, an exception
  message — multiplies the series count by the number of distinct values, which is how a metrics
  backend gets taken down by a deploy. Everything a `temporal_*` metric may be tagged by is
  enumerated here, and the values of `failure_reason` are a fixed list of atoms rather than
  whatever the failure happened to stringify to.

  `Temporal.Telemetry` asserts against `allowed_tags/0` so a new tag cannot be introduced without
  being considered.
  """

  @allowed_tags [
    :namespace,
    :task_queue,
    :workflow_type,
    :activity_type,
    :operation,
    :worker_type,
    :poller_type,
    :failure_reason,
    :nexus_service,
    :nexus_operation,
    :service_name
  ]

  @forbidden_tags [:workflow_id, :run_id, :activity_id, :attempt, :task_token]

  @failure_reasons [
    :application_error,
    :cancelled,
    :encoding_error,
    :grpc_error,
    :internal_error,
    :invalid_argument,
    :non_determinism_error,
    :not_found,
    :permission_denied,
    :resource_exhausted,
    :timeout,
    :unavailable,
    :unregistered,
    :unknown
  ]

  @grpc_reasons %{
    1 => :cancelled,
    3 => :invalid_argument,
    4 => :timeout,
    5 => :not_found,
    7 => :permission_denied,
    8 => :resource_exhausted,
    13 => :internal_error,
    14 => :unavailable,
    16 => :permission_denied
  }

  @spec allowed_tags() :: [atom()]
  def allowed_tags, do: @allowed_tags

  @spec forbidden_tags() :: [atom()]
  def forbidden_tags, do: @forbidden_tags

  @spec failure_reasons() :: [atom()]
  def failure_reasons, do: @failure_reasons

  @doc """
  Projects an arbitrary failure onto `failure_reasons/0`.

  Structural matching on `GRPC.RPCError` rather than a compile-time reference, because
  `:temporal_common` deliberately does not depend on the gRPC client.
  """
  @spec failure_reason(term()) :: atom()
  def failure_reason({:error, reason}), do: failure_reason(reason)
  def failure_reason({_kind, reason}) when is_map(reason), do: failure_reason(reason)

  def failure_reason(%{__struct__: GRPC.RPCError, status: status}),
    do: Map.get(@grpc_reasons, status, :grpc_error)

  def failure_reason(%Temporal.Failure.CancelledError{}), do: :cancelled
  def failure_reason(%Temporal.Failure.TimeoutError{}), do: :timeout
  def failure_reason(%Temporal.Failure.DeterminismError{}), do: :non_determinism_error
  def failure_reason(%Temporal.Failure.ServerError{}), do: :internal_error

  def failure_reason(%Temporal.Failure.ApplicationError{type: "NotFoundError"}), do: :unregistered

  def failure_reason(%Temporal.Failure.ApplicationError{type: "WorkflowNotRegistered"}),
    do: :unregistered

  def failure_reason(%Temporal.Failure.ApplicationError{}), do: :application_error

  def failure_reason(reason) when reason in @failure_reasons, do: reason
  def failure_reason(:timeout), do: :timeout
  def failure_reason({:unknown_rpc, _stub, _rpc}), do: :not_found
  def failure_reason(%{__exception__: true}), do: :application_error
  def failure_reason(_other), do: :unknown
end
