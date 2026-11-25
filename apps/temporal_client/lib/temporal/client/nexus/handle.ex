defmodule Temporal.Client.NexusOperationHandle do
  @moduledoc """
  A handle to one Nexus Operation Execution started from a client.

  Standalone Nexus Operations are a pre-release feature of Temporal Server 1.32 and later; see
  `Temporal.Client.Nexus` for how to enable them.

  An operation is addressed by its id, optionally narrowed by a run id. A handle obtained from
  `Temporal.Client.Nexus.start/6` carries the run the start created; one from
  `Temporal.Client.Nexus.get_handle/3` addresses the latest run unless a run id is given.
  """

  alias Temporal.Client.{Connection, Description, Error, Interception, Service}
  alias Temporal.Common.{FailureConverter, UUID}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection, :operation_id]
  defstruct [:connection, :operation_id, :run_id, :endpoint, :service, :operation]

  @type t :: %__MODULE__{}

  @wait_stages %{
    started: :NEXUS_OPERATION_WAIT_STAGE_STARTED,
    closed: :NEXUS_OPERATION_WAIT_STAGE_CLOSED
  }

  @doc false
  def new(connection, operation_id, options \\ []) do
    %__MODULE__{
      connection: connection,
      operation_id: operation_id,
      run_id: Keyword.get(options, :run_id, ""),
      endpoint: Keyword.get(options, :endpoint),
      service: Keyword.get(options, :service),
      operation: Keyword.get(options, :operation)
    }
  end

  @doc """
  Waits for the operation's outcome.

  The server's poll is a long poll that returns without a result when the operation has not
  reached the requested stage yet, so this re-polls until it has.

    * `:wait_stage` — `:closed` (default) waits for the final outcome; `:started` returns as soon
      as the operation has started, with `{:ok, :started}` if it is still running and with its
      outcome if it has already closed.
    * `:deadline` — milliseconds to keep polling for, or `:infinity` (default). A stuck operation
      would otherwise spin here forever with no way for the caller to give up.

  Returns `{:ok, value}`, `{:error, %Temporal.Failure.NexusOperationError{}}` for an operation
  that failed, or `{:error, :timeout}` when the deadline passes first.
  """
  @spec result(t(), keyword()) :: {:ok, term()} | {:error, term()}
  def result(handle, options \\ []) do
    Interception.call(handle.connection, :nexus_operation_result, input(handle, options), fn
      input ->
        deadline =
          case Keyword.get(input.options, :deadline, :infinity) do
            :infinity -> :infinity
            milliseconds -> System.monotonic_time(:millisecond) + milliseconds
          end

        poll(handle, input.options, deadline)
    end)
  end

  defp poll(handle, options, deadline) do
    if expired?(deadline) do
      {:error, :timeout}
    else
      request = %WS.PollNexusOperationExecutionRequest{
        namespace: namespace(handle, options),
        operation_id: handle.operation_id,
        run_id: handle.run_id || "",
        wait_stage:
          case Map.fetch(@wait_stages, Keyword.get(options, :wait_stage, :closed)) do
            {:ok, value} ->
              value

            :error ->
              raise ArgumentError,
                    ":wait_stage must be one of #{inspect(Map.keys(@wait_stages))}, got: " <>
                      inspect(Keyword.get(options, :wait_stage, :closed))
          end
      }

      options = Keyword.put_new(options, :timeout, handle.connection.long_poll_timeout)

      with {:ok, response} <- rpc(handle, :poll_nexus_operation_execution, request, options) do
        # `result` and `failure` are members of the `outcome` oneof, so the generated struct
        # carries them as a tagged tuple rather than as two fields.
        case response.outcome do
          nil ->
            # An empty long poll reports no stage; a poll that asked for `:started` and got
            # there reports the stage without an outcome. Polling again in the second case
            # would spin, because the server answers it immediately every time.
            if Keyword.get(options, :wait_stage, :closed) == :started and
                 Map.get(response, :wait_stage) in Map.values(@wait_stages) do
              {:ok, :started}
            else
              poll(handle, options, deadline)
            end

          {:failure, failure} ->
            {:error,
             %Temporal.Failure.NexusOperationError{
               message: failure.message || "nexus operation failed",
               endpoint: handle.endpoint,
               service: handle.service,
               operation: handle.operation,
               operation_token: handle.operation_id,
               cause:
                 FailureConverter.from_failure(failure, outcome_scoped(handle, options, response))
             }}

          {:result, result} ->
            {:ok, Connection.decode_one(outcome_scoped(handle, options, response), result)}
        end
      end
    end
  end

  defp expired?(:infinity), do: false
  defp expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  @doc """
  Describes the operation.

  Returns a `Temporal.Client.Description.NexusOperation` with search attributes typed and the input
  decoded through the connection's converter and codec chain; the untouched response, including the
  outcome, stays available as `:raw`.

  `:include_input` and `:include_outcome` default to true; both are payload-bearing, so a caller
  listing many operations may want them off.
  """
  @spec describe(t(), keyword()) ::
          {:ok, nil | Description.NexusOperation.t()} | {:error, term()}
  def describe(handle, options \\ []) do
    Interception.call(handle.connection, :describe_nexus_operation, input(handle, options), fn
      input ->
        request = %WS.DescribeNexusOperationExecutionRequest{
          namespace: namespace(handle, input.options),
          operation_id: input.operation_id,
          run_id: input.run_id,
          include_input: Keyword.get(input.options, :include_input, true),
          include_outcome: Keyword.get(input.options, :include_outcome, true)
        }

        with {:ok, response} <-
               rpc(handle, :describe_nexus_operation_execution, request, input.options) do
          {:ok,
           Description.NexusOperation.from_proto(
             Map.get(response, :info),
             scoped(handle, input.options, Map.get(response, :info)),
             input: Map.get(response, :input),
             raw: response
           )}
        end
    end)
  end

  @doc "Requests cancellation. The operation decides when — and whether — to honour it."
  @spec cancel(t(), String.t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def cancel(handle, reason \\ "", options \\ []) do
    input = Map.put(input(handle, options), :reason, reason)

    Interception.call(handle.connection, :cancel_nexus_operation, input, fn input ->
      request = %WS.RequestCancelNexusOperationExecutionRequest{
        namespace: namespace(handle, input.options),
        operation_id: input.operation_id,
        run_id: input.run_id,
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        reason: input.reason
      }

      rpc(handle, :request_cancel_nexus_operation_execution, request, input.options)
    end)
  end

  @doc "Terminates the operation outright, without waiting for it to acknowledge anything."
  @spec terminate(t(), String.t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def terminate(handle, reason \\ "", options \\ []) do
    input = Map.put(input(handle, options), :reason, reason)

    Interception.call(handle.connection, :terminate_nexus_operation, input, fn input ->
      request = %WS.TerminateNexusOperationExecutionRequest{
        namespace: namespace(handle, input.options),
        operation_id: input.operation_id,
        run_id: input.run_id,
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        reason: input.reason
      }

      rpc(handle, :terminate_nexus_operation_execution, request, input.options)
    end)
  end

  @doc "Deletes a closed operation's record from the server."
  @spec delete(t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def delete(handle, options \\ []) do
    request = %WS.DeleteNexusOperationExecutionRequest{
      namespace: namespace(handle, options),
      operation_id: handle.operation_id,
      run_id: handle.run_id || ""
    }

    rpc(handle, :delete_nexus_operation_execution, request, options)
  end

  defp input(handle, options),
    do: %{operation_id: handle.operation_id, run_id: handle.run_id || "", options: options}

  # The server reports the identity the operation was stored under, which is what its outcome
  # was written with. It matters for a handle built from an id alone, which knows none of it.
  defp outcome_scoped(handle, options, response) do
    case Map.get(response, :propagated_nexus_serialization_context) do
      nil -> scoped(handle, options)
      propagated -> Connection.for_nexus_outcome(scoped(handle, options), propagated)
    end
  end

  defp scoped(handle, options, info \\ nil) do
    handle.connection
    |> Connection.for_namespace(options)
    |> Connection.with_serialization_context(
      nexus_endpoint: handle.endpoint || (info && presence(Map.get(info, :endpoint))),
      nexus_service: handle.service || (info && presence(Map.get(info, :service))),
      nexus_operation: handle.operation || (info && presence(Map.get(info, :operation)))
    )
  end

  defp presence(nil), do: nil
  defp presence(""), do: nil
  defp presence(value), do: value

  defp namespace(handle, options),
    do: Keyword.get(options, :namespace, handle.connection.namespace)

  defp rpc(handle, name, request, options) do
    handle.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :nexus, operation_id: handle.operation_id, run_id: handle.run_id)
  end
end
