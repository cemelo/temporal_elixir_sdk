defmodule Temporal.Client.ActivityHandle do
  @moduledoc "A handle to one standalone Activity Execution."

  alias Temporal.Client.{Connection, Description, Error, Interception, Service}
  alias Temporal.Common.{FailureConverter, UUID}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection, :activity_id]
  defstruct [:connection, :activity_id, :run_id, :activity_type, :task_queue]

  @type t :: %__MODULE__{}

  def new(connection, activity_id, run_id \\ "", options \\ []) do
    %__MODULE__{
      connection: connection,
      activity_id: activity_id,
      run_id: run_id,
      activity_type: Keyword.get(options, :activity_type),
      task_queue: Keyword.get(options, :task_queue)
    }
  end

  @doc """
  Waits for the Activity Execution's outcome.

  `PollActivityExecution` is a long poll: it returns with no outcome once the server's own timeout
  passes, whether or not the Activity has finished. This re-polls until there is an outcome, the
  same way `Temporal.Client.NexusOperationHandle.result/2` and
  `Temporal.Client.WorkflowUpdateHandle.result/2` do. Issuing exactly one poll and reporting
  whatever came back meant any Activity outliving one seventy-second window answered
  `{:error, {:invalid_activity_outcome, nil}}` — an error describing nothing that had gone wrong.

    * `:deadline` — milliseconds to keep polling for, or `:infinity` (default). Returns
      `{:error, :timeout}` when it passes, so a stuck Activity cannot pin the caller forever.
    * `:timeout` — the timeout of a single poll, defaulting to the connection's long-poll timeout.

  Routed through the `:activity_result` interception stage, so an interceptor observes -- and can
  rewrite -- the decoded result rather than the protobuf outcome.
  """
  def result(handle, options \\ []) do
    Interception.call(handle.connection, :activity_result, input(handle, options), fn input ->
      deadline =
        case Keyword.get(input.options, :deadline, :infinity) do
          :infinity -> :infinity
          milliseconds -> System.monotonic_time(:millisecond) + milliseconds
        end

      poll(handle, input, deadline)
    end)
  end

  defp poll(handle, input, deadline) do
    if expired?(deadline) do
      {:error, :timeout}
    else
      request = %WS.PollActivityExecutionRequest{
        namespace: namespace(handle, input.options),
        activity_id: input.activity_id,
        run_id: input.run_id
      }

      options = Keyword.put_new(input.options, :timeout, handle.connection.long_poll_timeout)

      case rpc(handle, :poll_activity_execution, request, options) do
        {:ok, %{outcome: %{value: nil}}} ->
          poll(handle, input, deadline)

        {:ok, %{outcome: outcome} = response} when not is_nil(outcome) ->
          handle
          |> scoped(input.options)
          |> Connection.for_nexus_outcome(
            Map.get(response, :propagated_nexus_serialization_context)
          )
          |> decode_outcome(outcome)

        {:ok, _response} ->
          poll(handle, input, deadline)

        {:error, reason} ->
          if Error.grpc_status(reason) in [4, 13, 14],
            do: poll(handle, input, deadline),
            else: {:error, reason}
      end
    end
  end

  defp expired?(:infinity), do: false
  defp expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  @doc """
  Describes the Activity Execution.

  Returns a `Temporal.Client.Description.ActivityExecution` with search attributes typed and the
  payload-bearing fields — input, heartbeat details, last failure, header — decoded through the
  connection's converter and codec chain. The untouched response, including the outcome, stays
  available as `:raw`.
  """
  @spec describe(t(), keyword()) ::
          {:ok, nil | Description.ActivityExecution.t()} | {:error, term()}
  def describe(handle, options \\ []) do
    Interception.call(handle.connection, :describe_activity, input(handle, options), fn input ->
      request = %WS.DescribeActivityExecutionRequest{
        namespace: namespace(handle, input.options),
        activity_id: input.activity_id,
        run_id: input.run_id,
        include_input: Keyword.get(input.options, :include_input, true),
        include_outcome: Keyword.get(input.options, :include_outcome, true)
      }

      with {:ok, response} <- rpc(handle, :describe_activity_execution, request, input.options) do
        {:ok,
         Description.ActivityExecution.from_proto(
           Map.get(response, :info),
           scoped(handle, input.options, Map.get(response, :info)),
           input: Map.get(response, :input),
           raw: response
         )}
      end
    end)
  end

  def cancel(handle, reason \\ "", options \\ []) do
    input = Map.put(input(handle, options), :reason, reason)

    Interception.call(handle.connection, :cancel_activity, input, fn input ->
      request = %WS.RequestCancelActivityExecutionRequest{
        namespace: namespace(handle, input.options),
        activity_id: input.activity_id,
        run_id: input.run_id,
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        reason: input.reason
      }

      rpc(handle, :request_cancel_activity_execution, request, input.options)
    end)
  end

  def terminate(handle, reason \\ "", options \\ []) do
    input = Map.put(input(handle, options), :reason, reason)

    Interception.call(handle.connection, :terminate_activity, input, fn input ->
      request = %WS.TerminateActivityExecutionRequest{
        namespace: namespace(handle, input.options),
        activity_id: input.activity_id,
        run_id: input.run_id,
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        reason: input.reason
      }

      rpc(handle, :terminate_activity_execution, request, input.options)
    end)
  end

  defp input(handle, options),
    do: %{activity_id: handle.activity_id, run_id: handle.run_id || "", options: options}

  def delete(handle, options \\ []) do
    request = %WS.DeleteActivityExecutionRequest{
      namespace: namespace(handle, options),
      activity_id: handle.activity_id,
      run_id: handle.run_id || ""
    }

    rpc(handle, :delete_activity_execution, request, options)
  end

  def pause(handle, reason \\ "", options \\ []) do
    request = %WS.PauseActivityExecutionRequest{
      namespace: namespace(handle, options),
      activity_id: handle.activity_id,
      resource_id: Temporal.Common.ResourceId.activity(handle.activity_id),
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      reason: reason,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :pause_activity_execution, request, options)
  end

  def unpause(handle, options \\ []) do
    request = %WS.UnpauseActivityExecutionRequest{
      namespace: namespace(handle, options),
      activity_id: handle.activity_id,
      resource_id: Temporal.Common.ResourceId.activity(handle.activity_id),
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      reason: Keyword.get(options, :reason, ""),
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :unpause_activity_execution, request, options)
  end

  def reset(handle, options \\ []) do
    request = %WS.ResetActivityExecutionRequest{
      namespace: namespace(handle, options),
      activity_id: handle.activity_id,
      resource_id: Temporal.Common.ResourceId.activity(handle.activity_id),
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      keep_paused: Keyword.get(options, :keep_paused, false),
      restore_original_options: Keyword.get(options, :restore_original_options, false),
      reset_heartbeat: Keyword.get(options, :reset_heartbeat, false),
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :reset_activity_execution, request, options)
  end

  def update_options(handle, activity_options, update_mask, options \\ []) do
    request = %WS.UpdateActivityExecutionOptionsRequest{
      namespace: namespace(handle, options),
      activity_id: handle.activity_id,
      resource_id: Temporal.Common.ResourceId.activity(handle.activity_id),
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      activity_options: activity_options,
      update_mask: update_mask,
      restore_original: Keyword.get(options, :restore_original, false),
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :update_activity_execution_options, request, options)
  end

  defp scoped(handle, options, info \\ nil) do
    task_queue = info && Map.get(info, :task_queue)

    handle.connection
    |> Connection.for_namespace(options)
    |> Connection.with_serialization_context(
      activity_id: handle.activity_id,
      activity_type:
        handle.activity_type || (info && Map.get(info, :activity_type) && info.activity_type.name),
      task_queue: handle.task_queue || if(task_queue == "", do: nil, else: task_queue)
    )
  end

  defp decode_outcome(connection, %{value: {:result, payloads}}) do
    values = Connection.decode(connection, payloads)
    {:ok, if(match?([_], values), do: hd(values), else: values)}
  end

  defp decode_outcome(connection, %{value: {:failure, failure}}),
    do: {:error, FailureConverter.from_failure(failure, connection)}

  defp decode_outcome(_connection, outcome), do: {:error, {:invalid_activity_outcome, outcome}}

  defp namespace(handle, options),
    do: Keyword.get(options, :namespace, handle.connection.namespace)

  defp rpc(handle, name, request, options) do
    handle.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :activity, activity_id: handle.activity_id, run_id: handle.run_id)
  end
end
