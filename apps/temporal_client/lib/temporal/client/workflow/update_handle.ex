defmodule Temporal.Client.WorkflowUpdateHandle do
  @moduledoc "A reference to one Workflow Update."

  alias Temporal.Client.{Connection, Error, Service}
  alias Temporal.Common.FailureConverter
  alias Temporal.Failure.WorkflowUpdateFailedError
  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.Update.V1.{UpdateRef, WaitPolicy}
  alias Temporal.Api.Workflowservice.V1.PollWorkflowExecutionUpdateRequest

  @retry_delay 10

  @enforce_keys [:connection, :workflow_id, :update_id]
  defstruct [
    :connection,
    :workflow_id,
    :run_id,
    :update_id,
    :outcome,
    :stage,
    :link,
    :nexus_outcome
  ]

  @type t :: %__MODULE__{}

  def new(connection, options) do
    struct!(__MODULE__, Keyword.put(options, :connection, connection))
  end

  def result(handle, options \\ [])

  def result(%__MODULE__{outcome: outcome} = handle, _options) when not is_nil(outcome),
    do: decode_outcome(handle, outcome)

  def result(handle, options) do
    request = %PollWorkflowExecutionUpdateRequest{
      namespace: Keyword.get(options, :namespace, handle.connection.namespace),
      update_ref: %UpdateRef{
        workflow_execution: %WorkflowExecution{
          workflow_id: handle.workflow_id,
          run_id: handle.run_id || ""
        },
        update_id: handle.update_id
      },
      identity: handle.connection.identity,
      wait_policy: %WaitPolicy{
        lifecycle_stage: :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
      }
    }

    await_result(handle, request, result_deadline(options), options)
  end

  defp await_result(handle, request, deadline, options) do
    case call_timeout(handle.connection, deadline) do
      :expired ->
        deadline_exceeded()

      timeout ->
        case handle.connection
             |> Service.rpc(
               :workflow,
               :poll_workflow_execution_update,
               request,
               Keyword.put(options, :timeout, timeout)
             )
             |> Error.map(
               kind: :workflow,
               workflow_id: handle.workflow_id,
               run_id: handle.run_id,
               message: "failed to poll Workflow Update result"
             ) do
          {:ok, %{outcome: outcome} = response} when not is_nil(outcome) ->
            propagated =
              Map.get(response, :propagated_nexus_serialization_context) || handle.nexus_outcome

            decode_outcome(%{handle | nexus_outcome: propagated}, outcome)

          {:ok, _response} ->
            retry_result(handle, request, deadline, options)

          {:error, reason} ->
            if Error.grpc_status(reason) in [4, 13, 14] do
              retry_result(handle, request, deadline, options)
            else
              {:error, reason}
            end
        end
    end
  end

  defp retry_result(handle, request, deadline, options) do
    case retry_wait(deadline) do
      :retry -> await_result(handle, request, deadline, options)
      :expired -> deadline_exceeded()
    end
  end

  defp retry_wait(:infinity) do
    Process.sleep(@retry_delay)
    :retry
  end

  defp retry_wait(deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      remaining when remaining > 0 ->
        Process.sleep(min(@retry_delay, remaining))
        if expired?(deadline), do: :expired, else: :retry

      _expired ->
        :expired
    end
  end

  defp deadline_exceeded do
    {:error, %GRPC.RPCError{status: 4, message: "Update result deadline exceeded"}}
  end

  defp decode_outcome(handle, %{value: {:success, payloads}}) do
    values = Connection.decode(scoped(handle), payloads)
    {:ok, if(match?([_], values), do: hd(values), else: values)}
  end

  defp decode_outcome(handle, %{value: {:failure, failure}}) do
    cause = FailureConverter.from_failure(failure, scoped(handle))

    {:error,
     %WorkflowUpdateFailedError{
       message: "workflow update #{inspect(handle.update_id)} failed",
       workflow_id: handle.workflow_id,
       run_id: handle.run_id,
       update_id: handle.update_id,
       cause: cause
     }}
  end

  defp decode_outcome(_handle, outcome), do: {:error, {:unknown_update_outcome, outcome}}

  # An Update sent by a Nexus handler has its outcome written for the Nexus caller.
  defp scoped(handle) do
    handle.connection
    |> Connection.with_serialization_context(
      workflow_id: handle.workflow_id,
      run_id: if(handle.run_id in [nil, ""], do: nil, else: handle.run_id)
    )
    |> Connection.for_nexus_outcome(handle.nexus_outcome)
  end

  defp result_deadline(options) do
    case Keyword.get(options, :timeout, :infinity) do
      :infinity ->
        :infinity

      milliseconds when is_integer(milliseconds) ->
        System.monotonic_time(:millisecond) + milliseconds

      duration ->
        System.monotonic_time(:millisecond) + Temporal.Common.Duration.to_milliseconds(duration)
    end
  end

  defp call_timeout(connection, :infinity), do: connection.long_poll_timeout

  defp call_timeout(connection, deadline) do
    case deadline - System.monotonic_time(:millisecond) do
      remaining when remaining > 0 -> min(connection.long_poll_timeout, remaining)
      _expired -> :expired
    end
  end

  defp expired?(:infinity), do: false
  defp expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline
end
