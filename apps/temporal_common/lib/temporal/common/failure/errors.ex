# `failure_proto` preserves the wire form of decoded failures when they are forwarded.

defmodule Temporal.Failure.ApplicationError do
  @moduledoc """
  A user-code failure that can participate in Temporal retry policy.

  `category` marks a failure as expected rather than exceptional. Set it to `:benign` for a
  failure that is part of normal operation -- a validation rejection, a not-found -- so tooling can
  log it at a lower level and keep it out of error rates. It is `nil` for an ordinary failure.
  """
  defexception message: "application failure",
               type: "ApplicationError",
               non_retryable: false,
               details: [],
               next_retry_delay: nil,
               category: nil,
               stack_trace: nil,
               cause: nil,
               failure_proto: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Failure.CancelledError do
  @moduledoc """
  Raised when a workflow, activity, child, or scope is cancelled.

  `details` carries Temporal payload details and is what the failure converter serialises.
  `cancellation_details` is separate and local: a `Temporal.Activity.CancellationDetails` saying
  *why* an Activity was cancelled. The two are not interchangeable — overloading `details` would
  put a reason struct on the wire where other SDKs expect payloads.
  """
  defexception message: "cancelled",
               details: [],
               cause: nil,
               cancellation_details: nil,
               stack_trace: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.TimeoutError do
  @moduledoc "A Temporal timeout failure."
  defexception message: "timed out",
               timeout_type: nil,
               last_heartbeat_details: [],
               cause: nil,
               stack_trace: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.TerminatedError do
  @moduledoc "A workflow termination failure."
  defexception message: "terminated",
               identity: nil,
               cause: nil,
               stack_trace: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.ActivityError do
  @moduledoc "Wraps the underlying failure from an Activity execution."
  defexception message: "activity failed",
               stack_trace: nil,
               activity_id: nil,
               activity_type: nil,
               identity: nil,
               retry_state: nil,
               scheduled_event_id: nil,
               started_event_id: nil,
               cause: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.ChildWorkflowError do
  @moduledoc "Wraps the underlying failure from a Child Workflow execution."
  defexception message: "child workflow failed",
               stack_trace: nil,
               namespace: nil,
               workflow_id: nil,
               run_id: nil,
               workflow_type: nil,
               retry_state: nil,
               initiated_event_id: nil,
               started_event_id: nil,
               cause: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.NexusOperationError do
  @moduledoc "Wraps a Nexus operation failure."
  defexception message: "nexus operation failed",
               stack_trace: nil,
               endpoint: nil,
               service: nil,
               operation: nil,
               operation_token: nil,
               scheduled_event_id: nil,
               cause: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.NexusHandlerError do
  @moduledoc """
  A Nexus handler could not process an operation request.

  Distinct from `Temporal.Failure.NexusOperationError`, which is the *operation* failing — a
  terminal outcome the caller observes. A handler error says the handler itself could not act, and
  `retry_behavior` tells the server whether trying again can help.

  Raise this from a Nexus operation to control that decision. Without it every unexpected error is
  reported as a retryable `INTERNAL`, so a permanent condition — an unregistered service, an
  unparseable request — is retried forever.

      raise Temporal.Failure.NexusHandlerError,
        type: "NOT_FOUND",
        message: "no such tenant"

  `type` is one of the Nexus handler error types: `"BAD_REQUEST"`, `"UNAUTHORIZED"`,
  `"UNAUTHENTICATED"`, `"NOT_FOUND"`, `"RESOURCE_EXHAUSTED"`, `"INTERNAL"`, `"NOT_IMPLEMENTED"`,
  `"UNAVAILABLE"`, or `"UPSTREAM_TIMEOUT"`. Each has a default retry behaviour; set
  `retry_behavior` only to override it.
  """
  defexception message: "nexus handler failed",
               stack_trace: nil,
               type: "INTERNAL",
               retry_behavior: nil,
               cause: nil,
               failure_proto: nil

  @type t :: %__MODULE__{}

  @non_retryable ~w(BAD_REQUEST UNAUTHORIZED UNAUTHENTICATED NOT_FOUND NOT_IMPLEMENTED)

  @types @non_retryable ++ ~w(RESOURCE_EXHAUSTED INTERNAL UNAVAILABLE UPSTREAM_TIMEOUT)

  @doc "The Nexus handler error types."
  @spec types() :: [String.t()]
  def types, do: @types

  @doc """
  The retry behaviour for `error`, honouring an explicit override.

  Returns the protobuf enum value, so an unrecognised type falls back to the server's own default
  rather than guessing.
  """
  @spec retry_behavior(t()) :: atom()
  def retry_behavior(%__MODULE__{retry_behavior: behavior}) when not is_nil(behavior) do
    normalize = fn
      true -> :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      false -> :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
      :retryable -> :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE
      :non_retryable -> :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE
      behavior when is_atom(behavior) -> behavior
    end

    normalize.(behavior)
  end

  def retry_behavior(%__MODULE__{type: type}) when type in @non_retryable,
    do: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_NON_RETRYABLE

  def retry_behavior(%__MODULE__{type: type}) when type in @types,
    do: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE

  def retry_behavior(%__MODULE__{}), do: :NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_UNSPECIFIED
end

defmodule Temporal.Failure.ResetWorkflowError do
  @moduledoc """
  Raised when a Workflow run was reset.

  `last_heartbeat_details` carries whatever the Activity in progress had heartbeated, so work can
  resume from where the reset interrupted it.
  """
  defexception message: "workflow was reset",
               stack_trace: nil,
               last_heartbeat_details: [],
               cause: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.ServerError do
  @moduledoc "A failure originating in the Temporal service."
  defexception message: "server failure",
               non_retryable: false,
               cause: nil,
               stack_trace: nil,
               failure_proto: nil
end

defmodule Temporal.Failure.WorkflowContinuedAsNewError do
  @moduledoc """
  Raised when a Workflow closed by continuing as new and run following was disabled.

  `new_execution_run_id` is the run to follow to obtain the eventual result.
  """
  defexception message: "workflow continued as new", new_execution_run_id: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Failure.WorkflowFailedError do
  @moduledoc "Raised by a client handle when a Workflow closes unsuccessfully."
  defexception message: "workflow execution failed", cause: nil, status: nil
end

defmodule Temporal.Failure.WorkflowUpdateFailedError do
  @moduledoc """
  Raised by a client handle when a Workflow Update completes with a failure.

  The sibling of `Temporal.Failure.WorkflowFailedError`, and it lives here for the same reason:
  both wrap a converted `temporal.api.failure.v1.Failure` in `cause`, so the handler's own
  `Temporal.Failure.ApplicationError` survives intact. The wrapper is what distinguishes "the
  Update handler rejected this" from "the RPC that delivered the Update failed" — without it both
  arrive as a bare `ApplicationError` and a caller cannot tell which half broke.
  """
  defexception message: "workflow update failed",
               workflow_id: nil,
               run_id: nil,
               update_id: nil,
               cause: nil

  @type t :: %__MODULE__{}
end

defmodule Temporal.Failure.DeterminismError do
  @moduledoc """
  Raised when Workflow commands no longer match persisted history.

  A Workflow Task that fails this check fails *forever* — replay will keep producing the same
  divergence — so the error carries everything needed to diagnose it without reproducing it:
  which command was expected, which was produced, where in the stream, and a rule-based `:hint`
  at the likely cause.
  """
  defexception message: "nondeterministic workflow",
               expected: nil,
               actual: nil,
               event_id: nil,
               command_index: nil,
               hint: nil

  @doc """
  A likely explanation for a divergence, from its shape.

  Deliberately phrased as a suggestion: these are heuristics over the command stream, and a
  confident-sounding wrong diagnosis costs more than an unsure right one.
  """
  @spec hint(term(), term()) :: String.t()
  def hint(_expected, :end_of_execution),
    do:
      "The code stopped issuing commands earlier than the recorded history. A branch that " <>
        "previously ran no longer does — often a condition that now short-circuits."

  def hint([], _actual),
    do:
      "The code issued more commands than history records. New code is running before existing " <>
        "operations; guard it with `Temporal.Workflow.patched?/1`."

  def hint(expected, actual) when is_tuple(expected) and is_tuple(actual) do
    cond do
      elem(expected, 0) != elem(actual, 0) ->
        "A different kind of operation ran here (expected #{inspect(elem(expected, 0))}, got " <>
          "#{inspect(elem(actual, 0))}), so the code took a different path than it did " <>
          "originally. Guard the change with `Temporal.Workflow.patched?/1`."

      tuple_size(expected) > 1 and tuple_size(actual) > 1 and elem(expected, 1) != elem(actual, 1) ->
        "The same kind of operation ran with a different id (expected " <>
          "#{inspect(elem(expected, 1))}, got #{inspect(elem(actual, 1))}). The id is probably " <>
          "not deterministic — avoid generating it from wall-clock time or unseeded randomness."

      true ->
        "The operation matches by kind and id but differs in another identity field, such as its " <>
          "type name. A renamed Activity or Workflow module is the usual cause."
    end
  end

  def hint(_expected, _actual), do: "The command stream diverged from the recorded history."
end
