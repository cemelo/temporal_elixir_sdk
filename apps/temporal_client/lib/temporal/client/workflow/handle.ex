defmodule Temporal.Client.WorkflowHandle do
  @moduledoc "A durable reference to one Workflow Execution."

  alias Temporal.Client.{Connection, Description, Error, Interception, Service}
  alias Temporal.Client.Error.QueryRejectedError
  alias Temporal.Common.{FailureConverter, UUID}
  alias Temporal.Failure.WorkflowFailedError
  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Google.Protobuf.FieldMask
  alias Temporal.Api.Query.V1.WorkflowQuery
  alias Temporal.Api.Workflow.V1.WorkflowExecutionOptions
  alias Temporal.Api.Workflowservice.V1, as: WS

  @pause_options [:reason, :request_id, :namespace, :metadata, :timeout]
  @unpause_options @pause_options
  @update_options_options [:namespace, :metadata, :timeout]
  @reverse_history_options [:page_size, :next_page_token, :namespace, :metadata, :timeout]

  @enforce_keys [:connection, :workflow_id]
  defstruct [:connection, :workflow_id, :run_id, :first_execution_run_id, :result_run_id]

  @type t :: %__MODULE__{}

  def new(connection, options) do
    %__MODULE__{
      connection: connection,
      workflow_id: Keyword.fetch!(options, :workflow_id),
      run_id: Keyword.get(options, :run_id, ""),
      first_execution_run_id: Keyword.get(options, :first_execution_run_id, ""),
      result_run_id: Keyword.get(options, :result_run_id, Keyword.get(options, :run_id, ""))
    }
  end

  @spec result(t(), keyword()) :: {:ok, term()} | {:error, Exception.t() | term()}
  def result(handle, options \\ []) do
    deadline = result_deadline(options)
    follow_runs = Keyword.get(options, :follow_runs, true)

    await_close(
      handle,
      handle.result_run_id || handle.run_id || "",
      deadline,
      follow_runs,
      options
    )
  end

  @doc """
  Describes the Workflow Execution.

  Returns a `Temporal.Client.Description.WorkflowExecution` whose memo is decoded through the
  connection's codec chain and whose search attributes are typed. The full
  `DescribeWorkflowExecutionResponse` — pending Activities, pending children, callbacks — stays
  available as `:raw`.

  Routed through the `:describe_workflow` interception stage so cross-cutting concerns see the
  operation semantically, not as an already-converted protobuf request.
  """
  @spec describe(t(), keyword()) ::
          {:ok, Description.WorkflowExecution.t()} | {:error, term()}
  def describe(handle, options \\ []) do
    input = %{workflow_id: handle.workflow_id, run_id: handle.run_id, options: options}

    Interception.call(handle.connection, :describe_workflow, input, fn input ->
      request = %WS.DescribeWorkflowExecutionRequest{
        namespace: namespace(handle, input.options),
        execution: execution(handle)
      }

      with {:ok, response} <- rpc(handle, :describe_workflow_execution, request, input.options) do
        {:ok,
         Description.WorkflowExecution.from_proto(
           Map.get(response, :workflow_execution_info),
           scoped(handle, input.options),
           response
         )}
      end
    end)
  end

  def fetch_history(handle, options \\ []) do
    do_fetch_history(handle, Keyword.get(options, :next_page_token, <<>>), [], options)
  end

  @doc """
  Fetches this Workflow Execution's Event History from newest to oldest.

  All pages are fetched automatically. `:page_size` sets the maximum number of events requested
  per RPC, while `:next_page_token` selects the first page to fetch. Each response token is
  followed until the server returns an empty token. The result is a flat list of decoded
  `Temporal.Api.History.V1.HistoryEvent` messages in the server's stable reverse order.
  """
  def fetch_history_reverse(handle, options \\ []) do
    validate_options!(options, @reverse_history_options, :fetch_history_reverse)

    do_fetch_history_reverse(
      handle,
      Keyword.get(options, :next_page_token, <<>>),
      [],
      options
    )
  end

  def signal(handle, signal_name, args \\ [], options \\ []) do
    input = %{
      workflow_id: handle.workflow_id,
      run_id: handle.run_id,
      signal_name: to_string(signal_name),
      args: args,
      options: options
    }

    Interception.call(handle.connection, :signal_workflow, input, fn input ->
      request = %WS.SignalWorkflowExecutionRequest{
        namespace: namespace(handle, input.options),
        workflow_execution: execution(handle),
        signal_name: input.signal_name,
        input: Connection.encode(scoped(handle, input.options), input.args),
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        header:
          Temporal.Common.Payloads.header(
            Keyword.get(input.options, :headers),
            handle.connection
          )
      }

      rpc(handle, :signal_workflow_execution, request, input.options)
    end)
  end

  def query(handle, query_type, args \\ [], options \\ []) do
    input = %{
      workflow_id: handle.workflow_id,
      run_id: handle.run_id,
      query_type: to_string(query_type),
      args: args,
      options: options
    }

    Interception.call(handle.connection, :query_workflow, input, fn input ->
      query = %WorkflowQuery{
        query_type: input.query_type,
        query_args: Connection.encode(scoped(handle, input.options), input.args),
        header:
          Temporal.Common.Payloads.header(
            Keyword.get(input.options, :headers),
            handle.connection
          )
      }

      request = %WS.QueryWorkflowRequest{
        namespace: namespace(handle, input.options),
        execution: execution(handle),
        query: query,
        query_reject_condition:
          Keyword.get(input.options, :reject_condition, :QUERY_REJECT_CONDITION_UNSPECIFIED)
      }

      with {:ok, response} <-
             rpc(handle, :query_workflow, request, input.options, query_type: input.query_type) do
        if response.query_rejected do
          {:error,
           %QueryRejectedError{
             message: "query #{inspect(input.query_type)} rejected",
             status: response.query_rejected.status
           }}
        else
          {:ok,
           handle
           |> scoped(input.options)
           |> Connection.decode(response.query_result)
           |> unwrap()}
        end
      end
    end)
  end

  def start_update(handle, update_name, args \\ [], options \\ []) do
    input = %{
      workflow_id: handle.workflow_id,
      run_id: handle.run_id,
      update_name: update_name,
      args: args,
      options: options
    }

    Interception.call(handle.connection, :start_update, input, &do_start_update(handle, &1))
  end

  defp do_start_update(handle, input) do
    {request, update_id} =
      Temporal.Client.Workflow.workflow_update_request(
        handle.connection,
        handle.workflow_id,
        handle.run_id || "",
        handle.first_execution_run_id || "",
        input.update_name,
        input.args,
        input.options
      )

    with {:ok, response} <- rpc(handle, :update_workflow_execution, request, input.options) do
      {:ok,
       Temporal.Client.WorkflowUpdateHandle.new(handle.connection,
         workflow_id: handle.workflow_id,
         run_id: response.update_ref.workflow_execution.run_id,
         update_id: update_id,
         outcome: response.outcome,
         stage: Map.get(response, :stage),
         link: Map.get(response, :link),
         nexus_outcome: Map.get(response, :propagated_nexus_serialization_context)
       )}
    end
  end

  def execute_update(handle, update_name, args \\ [], options \\ []) do
    options =
      Keyword.put(options, :wait_for_stage, :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED)

    with {:ok, update_handle} <- start_update(handle, update_name, args, options) do
      Temporal.Client.WorkflowUpdateHandle.result(update_handle, options)
    end
  end

  def get_update_handle(handle, update_id, options \\ []) do
    Temporal.Client.WorkflowUpdateHandle.new(handle.connection,
      workflow_id: handle.workflow_id,
      run_id: Keyword.get(options, :run_id, handle.run_id),
      update_id: update_id
    )
  end

  def cancel(handle, options \\ []) do
    input = %{workflow_id: handle.workflow_id, run_id: handle.run_id, options: options}

    Interception.call(handle.connection, :cancel_workflow, input, fn input ->
      request = %WS.RequestCancelWorkflowExecutionRequest{
        namespace: namespace(handle, input.options),
        workflow_execution: execution(handle),
        identity: handle.connection.identity,
        request_id: Keyword.get_lazy(input.options, :request_id, &UUID.v4/0),
        first_execution_run_id: handle.first_execution_run_id || "",
        reason: Keyword.get(input.options, :reason, "")
      }

      rpc(handle, :request_cancel_workflow_execution, request, input.options)
    end)
  end

  def pause(handle, options \\ []) do
    validate_options!(options, @pause_options, :pause)

    request = %WS.PauseWorkflowExecutionRequest{
      namespace: namespace(handle, options),
      workflow_id: handle.workflow_id,
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      reason: Keyword.get(options, :reason, ""),
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :pause_workflow_execution, request, options)
  end

  def unpause(handle, options \\ []) do
    validate_options!(options, @unpause_options, :unpause)

    request = %WS.UnpauseWorkflowExecutionRequest{
      namespace: namespace(handle, options),
      workflow_id: handle.workflow_id,
      run_id: handle.run_id || "",
      identity: handle.connection.identity,
      reason: Keyword.get(options, :reason, ""),
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0)
    }

    rpc(handle, :unpause_workflow_execution, request, options)
  end

  def terminate(handle, reason \\ "", details \\ [], options \\ []) do
    input = %{
      workflow_id: handle.workflow_id,
      run_id: handle.run_id,
      reason: reason,
      details: details,
      options: options
    }

    Interception.call(handle.connection, :terminate_workflow, input, &do_terminate(handle, &1))
  end

  defp do_terminate(handle, %{reason: reason, details: details, options: options}) do
    request = %WS.TerminateWorkflowExecutionRequest{
      namespace: namespace(handle, options),
      workflow_execution: execution(handle),
      reason: reason,
      details: Connection.encode(scoped(handle, options), details),
      identity: handle.connection.identity,
      first_execution_run_id: handle.first_execution_run_id || ""
    }

    rpc(handle, :terminate_workflow_execution, request, options)
  end

  def delete(handle, options \\ []) do
    request = %WS.DeleteWorkflowExecutionRequest{
      namespace: namespace(handle, options),
      workflow_execution: execution(handle)
    }

    rpc(handle, :delete_workflow_execution, request, options)
  end

  def reset(handle, workflow_task_finish_event_id, reason, options \\ []) do
    request = %WS.ResetWorkflowExecutionRequest{
      namespace: namespace(handle, options),
      workflow_execution: execution(handle),
      reason: reason,
      workflow_task_finish_event_id: workflow_task_finish_event_id,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0),
      identity: handle.connection.identity,
      reset_reapply_exclude_types: Keyword.get(options, :exclude_types, [])
    }

    rpc(handle, :reset_workflow_execution, request, options)
  end

  @doc """
  Waits for a time-skipping fast-forward to finish.

  `fast_forward_id` is the id given in the execution's time-skipping configuration; see
  `Temporal.Client.TimeSkipping`. The server's poll is a long poll, so this re-polls on a poll
  timeout until `:deadline` milliseconds have passed (default `:infinity`).

  Returns `{:ok, info}` with the server's fast-forward info once the fast-forward has completed,
  `{:error, {:fast_forward_failed, reason}}` if the server reports it failed, and
  `{:error, :timeout}` when the deadline passes first. Experimental upstream.
  """
  @spec poll_time_skipping(t(), String.t(), keyword()) :: {:ok, term()} | {:error, term()}
  def poll_time_skipping(handle, fast_forward_id, options \\ []) do
    deadline =
      case Keyword.get(options, :deadline, :infinity) do
        :infinity -> :infinity
        milliseconds -> System.monotonic_time(:millisecond) + milliseconds
      end

    options = Keyword.put_new(options, :timeout, handle.connection.long_poll_timeout)
    do_poll_time_skipping(handle, fast_forward_id, options, deadline)
  end

  defp do_poll_time_skipping(handle, fast_forward_id, options, deadline) do
    if deadline != :infinity and System.monotonic_time(:millisecond) >= deadline do
      {:error, :timeout}
    else
      request = %WS.PollWorkflowExecutionTimeSkippingRequest{
        namespace: namespace(handle, options),
        workflow_execution: execution(handle),
        fast_forward_id: fast_forward_id
      }

      with {:ok, response} <-
             rpc(handle, :poll_workflow_execution_time_skipping, request, options) do
        case response.fast_forward_polling_result do
          :FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_COMPLETED ->
            {:ok, response.fast_forward_info}

          :FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED ->
            {:error, {:fast_forward_failed, response.failed_reason}}

          _poll_timeout ->
            do_poll_time_skipping(handle, fast_forward_id, options, deadline)
        end
      end
    end
  end

  def update_options(handle, workflow_execution_options, update_mask, options \\ []) do
    validate_generated_struct!(
      workflow_execution_options,
      WorkflowExecutionOptions,
      :workflow_execution_options
    )

    validate_generated_struct!(update_mask, FieldMask, :update_mask)
    validate_options!(options, @update_options_options, :update_options)

    request = %WS.UpdateWorkflowExecutionOptionsRequest{
      namespace: namespace(handle, options),
      workflow_execution: execution(handle),
      workflow_execution_options: workflow_execution_options,
      update_mask: update_mask,
      identity: handle.connection.identity
    }

    rpc(handle, :update_workflow_execution_options, request, options)
  end

  defp await_close(handle, run_id, deadline, follow_runs, options) do
    if expired?(deadline) do
      {:error, %GRPC.RPCError{status: 4, message: "Workflow result deadline exceeded"}}
    else
      poll_close(handle, run_id, deadline, follow_runs, options)
    end
  end

  defp poll_close(handle, run_id, deadline, follow_runs, options) do
    request = %WS.GetWorkflowExecutionHistoryRequest{
      namespace: namespace(handle, options),
      execution: %WorkflowExecution{workflow_id: handle.workflow_id, run_id: run_id},
      maximum_page_size: 1,
      wait_new_event: true,
      history_event_filter_type: :HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT,
      skip_archival: true
    }

    timeout = call_timeout(handle.connection, deadline)

    case rpc(
           handle,
           :get_workflow_execution_history,
           request,
           Keyword.put(options, :timeout, timeout)
         ) do
      {:ok, %{history: %{events: [event | _]}} = response} ->
        # Present when a Nexus handler started the Workflow: its outcome was written for the
        # Nexus caller, under the operation's identity.
        options =
          case Map.get(response, :propagated_nexus_serialization_context) do
            nil -> options
            propagated -> Keyword.put(options, :__nexus_outcome__, propagated)
          end

        close_result(handle, event, deadline, follow_runs, options)

      {:ok, _} ->
        await_close(handle, run_id, deadline, follow_runs, options)

      {:error, reason} ->
        if Error.grpc_status(reason) in [4, 13, 14] and not expired?(deadline) do
          await_close(handle, run_id, deadline, follow_runs, options)
        else
          {:error, reason}
        end
    end
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_completed_event_attributes, attrs}},
         deadline,
         true,
         options
       )
       when attrs.new_execution_run_id != "" do
    await_close(handle, attrs.new_execution_run_id, deadline, true, options)
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_completed_event_attributes, attrs}},
         _deadline,
         _follow_runs,
         options
       ) do
    values = Connection.decode(outcome_scoped(handle, options), attrs.result)
    {:ok, unwrap(values)}
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_failed_event_attributes, attrs}},
         deadline,
         true,
         options
       )
       when attrs.new_execution_run_id != "" do
    await_close(handle, attrs.new_execution_run_id, deadline, true, options)
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_failed_event_attributes, attrs}},
         _deadline,
         _follow_runs,
         options
       ) do
    cause = FailureConverter.from_failure(attrs.failure, outcome_scoped(handle, options))

    {:error,
     %WorkflowFailedError{status: :failed, cause: cause, message: "workflow execution failed"}}
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_canceled_event_attributes, attrs}},
         _deadline,
         _follow_runs,
         options
       ) do
    cause = %Temporal.Failure.CancelledError{
      details: Connection.decode(scoped(handle, options), attrs.details)
    }

    {:error,
     %WorkflowFailedError{
       status: :cancelled,
       cause: cause,
       message: "workflow execution cancelled"
     }}
  end

  defp close_result(
         _handle,
         %{attributes: {:workflow_execution_terminated_event_attributes, attrs}},
         _,
         _,
         _
       ) do
    cause = %Temporal.Failure.TerminatedError{message: attrs.reason, identity: attrs.identity}

    {:error,
     %WorkflowFailedError{
       status: :terminated,
       cause: cause,
       message: "workflow execution terminated"
     }}
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_timed_out_event_attributes, attrs}},
         deadline,
         true,
         options
       )
       when attrs.new_execution_run_id != "" do
    await_close(handle, attrs.new_execution_run_id, deadline, true, options)
  end

  defp close_result(
         _handle,
         %{attributes: {:workflow_execution_timed_out_event_attributes, _}},
         _,
         _,
         _
       ) do
    {:error, %WorkflowFailedError{status: :timed_out, message: "workflow execution timed out"}}
  end

  defp close_result(
         handle,
         %{attributes: {:workflow_execution_continued_as_new_event_attributes, attrs}},
         deadline,
         true,
         options
       ) do
    await_close(handle, attrs.new_execution_run_id, deadline, true, options)
  end

  defp close_result(
         _handle,
         %{attributes: {:workflow_execution_continued_as_new_event_attributes, attrs}},
         _deadline,
         false,
         _options
       ) do
    # Without run following the chain stops here, but the caller still needs the run to follow.
    {:error,
     %Temporal.Failure.WorkflowContinuedAsNewError{
       new_execution_run_id: attrs.new_execution_run_id
     }}
  end

  defp close_result(_handle, event, _, _, _), do: {:error, {:unknown_close_event, event}}

  defp do_fetch_history(handle, token, events, options) do
    request = %WS.GetWorkflowExecutionHistoryRequest{
      namespace: namespace(handle, options),
      execution: execution(handle),
      maximum_page_size: Keyword.get(options, :page_size, 1_000),
      next_page_token: token,
      history_event_filter_type: :HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
      skip_archival: Keyword.get(options, :skip_archival, false)
    }

    with {:ok, response} <- rpc(handle, :get_workflow_execution_history, request, options) do
      accumulated = events ++ if(response.history, do: response.history.events, else: [])

      if response.next_page_token == <<>> do
        {:ok, accumulated}
      else
        do_fetch_history(handle, response.next_page_token, accumulated, options)
      end
    end
  end

  defp do_fetch_history_reverse(handle, token, reversed_events, options) do
    request = %WS.GetWorkflowExecutionHistoryReverseRequest{
      namespace: namespace(handle, options),
      execution: execution(handle),
      maximum_page_size: Keyword.get(options, :page_size, 1_000),
      next_page_token: token
    }

    with {:ok, response} <-
           rpc(handle, :get_workflow_execution_history_reverse, request, options) do
      page_events = if(response.history, do: response.history.events, else: [])
      reversed_events = Enum.reverse(page_events, reversed_events)

      if response.next_page_token == <<>> do
        {:ok, Enum.reverse(reversed_events)}
      else
        do_fetch_history_reverse(handle, response.next_page_token, reversed_events, options)
      end
    end
  end

  defp validate_generated_struct!(value, module, name) do
    unless is_struct(value, module) do
      raise ArgumentError, "#{name} must be a %#{inspect(module)}{}"
    end
  end

  defp validate_options!(options, allowed_options, operation) do
    unless Keyword.keyword?(options) do
      raise ArgumentError, "options for #{operation} must be a keyword list"
    end

    case Enum.find(Keyword.keys(options), &(&1 not in allowed_options)) do
      nil -> :ok
      option -> raise ArgumentError, "unsupported option #{inspect(option)} for #{operation}"
    end
  end

  defp execution(handle),
    do: %WorkflowExecution{workflow_id: handle.workflow_id, run_id: handle.run_id || ""}

  defp namespace(handle, options),
    do: Keyword.get(options, :namespace, handle.connection.namespace)

  defp rpc(handle, name, request, options, context \\ []) do
    kind = if name == :query_workflow, do: :query, else: :workflow

    handle.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(
      Keyword.merge(
        [kind: kind, workflow_id: handle.workflow_id, run_id: handle.run_id],
        context
      )
    )
  end

  defp unwrap([]), do: nil
  defp unwrap([value]), do: value
  defp unwrap(values), do: values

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

  defp call_timeout(connection, deadline),
    do: min(connection.long_poll_timeout, max(deadline - System.monotonic_time(:millisecond), 1))

  defp expired?(:infinity), do: false
  defp expired?(deadline), do: System.monotonic_time(:millisecond) >= deadline

  defp outcome_scoped(handle, options) do
    handle
    |> scoped(options)
    |> Connection.for_nexus_outcome(Keyword.get(options, :__nexus_outcome__))
  end

  defp scoped(handle, options) do
    handle.connection
    |> Connection.for_namespace(options)
    |> Connection.with_serialization_context(workflow_id: handle.workflow_id)
  end
end
