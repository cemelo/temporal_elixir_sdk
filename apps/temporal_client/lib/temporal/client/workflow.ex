defmodule Temporal.Client.Workflow do
  @moduledoc "Starts, lists, counts, and obtains handles for Workflow Executions."

  alias Temporal.Client.{Connection, Description, EagerDispatch, Error, Interception, Options}
  alias Temporal.Client.{Service, UserMetadata}
  alias Temporal.Common.{Duration, Payloads, RetryPolicy, SearchAttributes, UUID}
  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Update.V1
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}
  @type update_with_start_handles ::
          {Temporal.Client.WorkflowHandle.t(), Temporal.Client.WorkflowUpdateHandle.t()}

  @signal_with_start_options [
    :id,
    :task_queue,
    :namespace,
    :request_id,
    :execution_timeout,
    :run_timeout,
    :task_timeout,
    :id_reuse_policy,
    :id_conflict_policy,
    :retry_policy,
    :cron_schedule,
    :memo,
    :search_attributes,
    :headers,
    :start_delay,
    :priority,
    :versioning_override,
    :user_metadata,
    :links,
    :time_skipping_config,
    :metadata,
    :timeout
  ]

  @update_with_start_options [
    :id,
    :task_queue,
    :namespace,
    :request_id,
    :execution_timeout,
    :run_timeout,
    :task_timeout,
    :id_reuse_policy,
    :id_conflict_policy,
    :retry_policy,
    :memo,
    :search_attributes,
    :headers,
    :priority,
    :versioning_override,
    :user_metadata,
    :links,
    :time_skipping_config,
    :completion_callbacks,
    :on_conflict_options,
    :request_eager_execution,
    :update_id,
    :wait_for_stage,
    :metadata,
    :timeout
  ]

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @spec start(t(), module() | String.t(), [term()], keyword()) ::
          {:ok, Temporal.Client.WorkflowHandle.t()} | {:error, term()}
  def start(client, workflow, args \\ [], options) do
    input = %{workflow_type: workflow, args: args, options: options}
    Interception.call(client.connection, :start_workflow, input, &do_start(client, &1))
  end

  defp do_start(client, %{workflow_type: workflow, args: args, options: options}) do
    connection = client.connection

    converted =
      workflow_start_request(
        client,
        workflow,
        args,
        options,
        :WORKFLOW_ID_CONFLICT_POLICY_FAIL
      )

    reservation = eager_reservation(converted, options)

    request = %WS.StartWorkflowExecutionRequest{
      converted
      | request_eager_execution: reservation != nil,
        on_conflict_options: Keyword.get(options, :on_conflict_options),
        completion_callbacks: Keyword.get(options, :completion_callbacks, []),
        propagated_nexus_serialization_context:
          Keyword.get(options, :propagated_nexus_serialization_context)
    }

    case Service.rpc(connection, :workflow, :start_workflow_execution, request, options) do
      {:ok, response} ->
        EagerDispatch.settle(reservation, Map.get(response, :eager_workflow_task))
        {:ok, workflow_handle(connection, request.workflow_id, response.run_id, response.run_id)}

      error ->
        EagerDispatch.settle(reservation, nil)
        Error.map(error, start_error_context(request, "failed to start Workflow"))
    end
  end

  defp start_error_context(request, message) do
    [
      kind: :workflow,
      workflow_id: request.workflow_id,
      workflow_type: request.workflow_type && request.workflow_type.name,
      message: message
    ]
  end

  # Eager start is only requested when a Worker in this VM can actually run the returned task. A
  # request the local Worker could not serve would strand the Workflow Task, so the flag is dropped
  # rather than sent optimistically.
  defp eager_reservation(request, options) do
    if Keyword.get(options, :request_eager_execution, false) do
      EagerDispatch.reserve(options, request.namespace, request.task_queue.name)
    end
  end

  @doc """
  Signals a Workflow Execution, starting it with `workflow_args` when necessary.

  The generated request has one header field. Pass its values with the `:headers` option.
  """
  @spec signal_with_start(t(), module() | String.t(), atom() | String.t(), keyword()) ::
          {:ok, Temporal.Client.WorkflowHandle.t()} | {:error, term()}
  def signal_with_start(client, workflow, signal_name, options) do
    signal_with_start(client, workflow, [], signal_name, [], options)
  end

  @spec signal_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          keyword()
        ) :: {:ok, Temporal.Client.WorkflowHandle.t()} | {:error, term()}
  def signal_with_start(client, workflow, workflow_args, signal_name, options) do
    signal_with_start(client, workflow, workflow_args, signal_name, [], options)
  end

  @spec signal_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          [term()],
          keyword()
        ) :: {:ok, Temporal.Client.WorkflowHandle.t()} | {:error, term()}
  @doc """
  Signals a Workflow, starting it first if it is not already running.

  Routed through the `:signal_with_start` interception stage so cross-cutting concerns -- tracing
  above all -- can inject headers into the start half. Without it a Workflow started this way
  begins a detached trace.
  """
  def signal_with_start(client, workflow, workflow_args, signal_name, signal_args, options) do
    input = %{
      workflow_type: workflow,
      args: workflow_args,
      signal_name: signal_name,
      signal_args: signal_args,
      options: options
    }

    Interception.call(client.connection, :signal_with_start, input, fn input ->
      do_signal_with_start(
        client,
        input.workflow_type,
        input.args,
        input.signal_name,
        input.signal_args,
        input.options
      )
    end)
  end

  defp do_signal_with_start(client, workflow, workflow_args, signal_name, signal_args, options) do
    validate_signal_with_start_options!(options)
    connection = Connection.for_namespace(client.connection, options)

    converted =
      workflow_start_request(
        client,
        workflow,
        workflow_args,
        options,
        :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
      )

    request = %WS.SignalWithStartWorkflowExecutionRequest{
      namespace: converted.namespace,
      workflow_id: converted.workflow_id,
      workflow_type: converted.workflow_type,
      task_queue: converted.task_queue,
      input: converted.input,
      workflow_execution_timeout: converted.workflow_execution_timeout,
      workflow_run_timeout: converted.workflow_run_timeout,
      workflow_task_timeout: converted.workflow_task_timeout,
      identity: converted.identity,
      request_id: converted.request_id,
      workflow_id_reuse_policy: converted.workflow_id_reuse_policy,
      workflow_id_conflict_policy: converted.workflow_id_conflict_policy,
      signal_name: to_string(signal_name),
      signal_input:
        Connection.encode(
          Connection.with_serialization_context(connection,
            workflow_id: converted.workflow_id
          ),
          signal_args
        ),
      retry_policy: converted.retry_policy,
      cron_schedule: converted.cron_schedule,
      memo: converted.memo,
      search_attributes: converted.search_attributes,
      header: converted.header,
      workflow_start_delay: converted.workflow_start_delay,
      user_metadata: converted.user_metadata,
      links: converted.links,
      versioning_override: converted.versioning_override,
      priority: converted.priority,
      time_skipping_config: converted.time_skipping_config
    }

    case Service.rpc(
           connection,
           :workflow,
           :signal_with_start_workflow_execution,
           request,
           options
         ) do
      {:ok, response} ->
        first_execution_run_id = if response.started, do: response.run_id, else: ""

        {:ok,
         workflow_handle(
           connection,
           request.workflow_id,
           response.run_id,
           first_execution_run_id
         )}

      error ->
        Error.map(error, start_error_context(converted, "failed to signal-with-start Workflow"))
    end
  end

  @doc """
  Starts or selects a Workflow Execution and sends its first Update atomically.

  Temporal API `1.62.13` represents this as exactly two generated operation wrappers in
  `[StartWorkflow, UpdateWorkflow]` order. The request and response wrappers use different oneof
  fields: `:operation` and `:response`, respectively. The Workflow ID is also copied to the
  top-level `resource_id` used for routing.

  The start defaults to `WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING`. `:headers` are encoded onto
  both nested requests. ExecuteMultiOperation does not support eager execution, cron schedules,
  or start delays; these options are rejected before the RPC.

  Returns both the Workflow and Update handles. If an existing Workflow is selected, the
  Workflow handle's `first_execution_run_id` is empty because the API does not return that
  execution chain's first run ID.
  """
  @spec start_update_with_start(t(), module() | String.t(), atom() | String.t(), keyword()) ::
          {:ok, update_with_start_handles()} | {:error, term()}
  def start_update_with_start(client, workflow, update_name, options) do
    start_update_with_start(client, workflow, [], update_name, [], options)
  end

  @spec start_update_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          keyword()
        ) :: {:ok, update_with_start_handles()} | {:error, term()}
  def start_update_with_start(client, workflow, workflow_args, update_name, options) do
    start_update_with_start(client, workflow, workflow_args, update_name, [], options)
  end

  @spec start_update_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          [term()],
          keyword()
        ) :: {:ok, update_with_start_handles()} | {:error, term()}
  @doc """
  Starts a Workflow Update, starting the Workflow first if it is not already running.

  Routed through the `:start_update_with_start` interception stage for the same reason as
  `signal_with_start/6`.
  """
  def start_update_with_start(
        client,
        workflow,
        workflow_args,
        update_name,
        update_args,
        options
      ) do
    input = %{
      workflow_type: workflow,
      args: workflow_args,
      update_name: update_name,
      update_args: update_args,
      options: options
    }

    Interception.call(client.connection, :start_update_with_start, input, fn input ->
      do_start_update_with_start(
        client,
        input.workflow_type,
        input.args,
        input.update_name,
        input.update_args,
        input.options
      )
    end)
  end

  defp do_start_update_with_start(
         client,
         workflow,
         workflow_args,
         update_name,
         update_args,
         options
       ) do
    validate_update_with_start_options!(options)
    connection = client.connection

    converted =
      workflow_start_request(
        client,
        workflow,
        workflow_args,
        options,
        :WORKFLOW_ID_CONFLICT_POLICY_USE_EXISTING
      )

    start_request = %WS.StartWorkflowExecutionRequest{
      converted
      | completion_callbacks: Keyword.get(options, :completion_callbacks, []),
        on_conflict_options: Keyword.get(options, :on_conflict_options)
    }

    {update_request, update_id} =
      workflow_update_request(
        connection,
        start_request.workflow_id,
        "",
        "",
        update_name,
        update_args,
        options
      )

    request = %WS.ExecuteMultiOperationRequest{
      namespace: start_request.namespace,
      resource_id: start_request.workflow_id,
      operations: [
        %WS.ExecuteMultiOperationRequest.Operation{
          operation: {:start_workflow, start_request}
        },
        %WS.ExecuteMultiOperationRequest.Operation{
          operation: {:update_workflow, update_request}
        }
      ]
    }

    case Service.rpc(connection, :workflow, :execute_multi_operation, request, options) do
      {:ok, response} ->
        multi_operation_handles(connection, start_request.workflow_id, update_id, response)

      error ->
        Error.map(
          error,
          start_error_context(start_request, "failed to start Update-with-Start")
        )
    end
  end

  @doc """
  Executes an Update-with-Start and waits for the decoded Update result.

  This forces the completed lifecycle stage and delegates outcome decoding, including failure
  conversion, to `Temporal.Client.WorkflowUpdateHandle.result/2`.
  """
  @spec execute_update_with_start(t(), module() | String.t(), atom() | String.t(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def execute_update_with_start(client, workflow, update_name, options) do
    execute_update_with_start(client, workflow, [], update_name, [], options)
  end

  @spec execute_update_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          keyword()
        ) :: {:ok, term()} | {:error, term()}
  def execute_update_with_start(client, workflow, workflow_args, update_name, options) do
    execute_update_with_start(client, workflow, workflow_args, update_name, [], options)
  end

  @spec execute_update_with_start(
          t(),
          module() | String.t(),
          [term()],
          atom() | String.t(),
          [term()],
          keyword()
        ) :: {:ok, term()} | {:error, term()}
  def execute_update_with_start(
        client,
        workflow,
        workflow_args,
        update_name,
        update_args,
        options
      ) do
    options =
      Keyword.put(options, :wait_for_stage, :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED)

    with {:ok, {_workflow_handle, update_handle}} <-
           start_update_with_start(
             client,
             workflow,
             workflow_args,
             update_name,
             update_args,
             options
           ) do
      Temporal.Client.WorkflowUpdateHandle.result(update_handle, options)
    end
  end

  @spec execute(t(), module() | String.t(), [term()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def execute(client, workflow, args \\ [], options) do
    with {:ok, handle} <- start(client, workflow, args, options) do
      Temporal.Client.WorkflowHandle.result(handle, options)
    end
  end

  @doc """
  Builds a handle for an existing Workflow Execution.

  Pass `:first_execution_run_id` to bind the handle to one execution chain: cancellation and
  termination then refuse to act on a later run started after a continue-as-new or retry.
  """
  def get_handle(%__MODULE__{connection: connection}, workflow_id, run_id \\ "", options \\ []) do
    Temporal.Client.WorkflowHandle.new(connection,
      workflow_id: workflow_id,
      run_id: run_id,
      first_execution_run_id: Keyword.get(options, :first_execution_run_id, "")
    )
  end

  def get_update_handle(
        %__MODULE__{connection: connection},
        workflow_id,
        update_id,
        options \\ []
      ) do
    Temporal.Client.WorkflowUpdateHandle.new(connection,
      workflow_id: workflow_id,
      run_id: Keyword.get(options, :run_id, ""),
      update_id: update_id
    )
  end

  @doc """
  Lists one page of Workflow Executions.

  Each entry is a `Temporal.Client.Description.WorkflowExecution` with its memo and search
  attributes decoded; `:next_page_token` is unchanged so manual paging still works, and `:raw`
  holds the untouched response.
  """
  @spec list(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def list(%__MODULE__{connection: connection}, query \\ "", options \\ []) do
    connection = Connection.for_namespace(connection, options)

    request = %WS.ListWorkflowExecutionsRequest{
      namespace: connection.namespace,
      page_size: Keyword.get(options, :page_size, 100),
      next_page_token: Keyword.get(options, :next_page_token, <<>>),
      query: query
    }

    case Service.rpc(connection, :workflow, :list_workflow_executions, request, options) do
      {:ok, response} ->
        {:ok,
         %{
           executions:
             response
             |> Map.get(:executions)
             |> List.wrap()
             |> Enum.map(fn info ->
               scoped =
                 Connection.with_serialization_context(connection,
                   workflow_id: info.execution && info.execution.workflow_id
                 )

               Description.WorkflowExecution.from_proto(info, scoped)
             end),
           next_page_token: Map.get(response, :next_page_token),
           raw: response
         }}

      error ->
        Error.map(error, kind: :workflow, message: "failed to list Workflow Executions")
    end
  end

  @doc """
  Streams every matching Workflow Execution, following pagination tokens as they are consumed.

  The stream is lazy: pages are fetched only as entries are demanded, so `Enum.take(stream, 5)`
  over a large namespace fetches one page. A failed page raises, because a `Stream` has no error
  channel — use `list/3` when you need to handle paging errors yourself.
  """
  @spec stream(t(), String.t(), keyword()) :: Enumerable.t()
  def stream(%__MODULE__{} = client, query \\ "", options \\ []) do
    Stream.resource(
      fn -> {:start, <<>>} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          case list(client, query, Keyword.put(options, :next_page_token, token)) do
            {:ok, %{executions: entries, next_page_token: next}} ->
              {entries, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Temporal Workflow Executions failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc """
  Streams `{execution, history}` pairs for every matching Workflow Execution.

  The bulk-replay entry point: pull every execution matching a query and replay them all against
  candidate code before deploying it. Lazy in both dimensions — a history is fetched only when its
  pair is demanded — so this is usable over a namespace too large to hold in memory.

      client
      |> Temporal.Client.Workflow.stream_histories(~s(WorkflowType = "MyWorkflow"))
      |> Stream.map(fn {_execution, history} -> history end)
      |> then(&Temporal.Testing.Replayer.replay_stream(MyWorkflow, &1))
  """
  @spec stream_histories(t(), String.t(), keyword()) :: Enumerable.t()
  def stream_histories(%__MODULE__{connection: connection} = client, query \\ "", options \\ []) do
    client
    |> stream(query, options)
    |> Stream.map(fn execution ->
      workflow_id = execution.workflow_id
      run_id = execution.run_id

      handle =
        Temporal.Client.WorkflowHandle.new(connection,
          workflow_id: workflow_id,
          run_id: run_id
        )

      case Temporal.Client.WorkflowHandle.fetch_history(handle, options) do
        {:ok, history} ->
          {execution, history}

        {:error, reason} ->
          raise "fetching history for #{workflow_id}/#{run_id} failed: #{inspect(reason)}"
      end
    end)
  end

  @doc """
  Counts Workflow Executions matching a visibility query.

  Returns `%{count: integer, groups: [...], raw: response}`. Each group's `:group_values` are the
  decoded search-attribute values the server grouped by, not their payloads.
  """
  @spec count(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def count(%__MODULE__{connection: connection}, query \\ "", options \\ []) do
    request = %WS.CountWorkflowExecutionsRequest{
      namespace: Keyword.get(options, :namespace, connection.namespace),
      query: query
    }

    case Service.rpc(connection, :workflow, :count_workflow_executions, request, options) do
      {:ok, response} ->
        {:ok, Description.count(response)}

      error ->
        Error.map(error, kind: :workflow, message: "failed to count Workflow Executions")
    end
  end

  def rpc(%__MODULE__{connection: connection}, name, request, options \\ []) do
    connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :workflow)
  end

  @doc false
  def workflow_update_request(
        connection,
        workflow_id,
        run_id,
        first_execution_run_id,
        update_name,
        args,
        options
      ) do
    update_id = Keyword.get_lazy(options, :update_id, &UUID.v4/0)
    connection = Connection.for_namespace(connection, options)

    context_run_id = if run_id in [nil, ""], do: nil, else: run_id

    scoped =
      Connection.with_serialization_context(connection,
        workflow_id: workflow_id,
        run_id: context_run_id
      )

    request = %WS.UpdateWorkflowExecutionRequest{
      namespace: connection.namespace,
      workflow_execution: %WorkflowExecution{workflow_id: workflow_id, run_id: run_id},
      first_execution_run_id: first_execution_run_id,
      wait_policy: %V1.WaitPolicy{
        lifecycle_stage:
          Keyword.get(
            options,
            :wait_for_stage,
            :UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
          )
      },
      request: %V1.Request{
        meta: %V1.Meta{update_id: update_id, identity: connection.identity},
        input: %V1.Input{
          name: to_string(update_name),
          args: Connection.encode(scoped, args),
          header: Payloads.header(Keyword.get(options, :headers), connection)
        },
        # Set by a Nexus handler backing an operation with this Update: the request id makes a
        # retried Nexus start idempotent, and the callback delivers the Update's outcome.
        request_id: Keyword.get(options, :request_id, ""),
        completion_callbacks: Keyword.get(options, :completion_callbacks, []),
        links: Keyword.get(options, :links, []),
        propagated_nexus_serialization_context:
          Keyword.get(options, :propagated_nexus_serialization_context)
      }
    }

    {request, update_id}
  end

  defp workflow_start_request(client, workflow, args, options, default_conflict_policy) do
    connection = Connection.for_namespace(client.connection, options)
    workflow_id = Keyword.fetch!(options, :id)
    scoped = Connection.with_serialization_context(connection, workflow_id: workflow_id)

    %WS.StartWorkflowExecutionRequest{
      namespace: connection.namespace,
      workflow_id: workflow_id,
      workflow_type: %WorkflowType{name: Options.workflow_type(workflow)},
      task_queue: %TaskQueue{
        name: Keyword.fetch!(options, :task_queue),
        kind: :TASK_QUEUE_KIND_NORMAL
      },
      input: Connection.encode(scoped, args),
      workflow_execution_timeout: Duration.to_proto(Keyword.get(options, :execution_timeout)),
      workflow_run_timeout: Duration.to_proto(Keyword.get(options, :run_timeout)),
      workflow_task_timeout: Duration.to_proto(Keyword.get(options, :task_timeout)),
      identity: connection.identity,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0),
      workflow_id_reuse_policy:
        Keyword.get(options, :id_reuse_policy, :WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE),
      workflow_id_conflict_policy:
        Keyword.get(options, :id_conflict_policy, default_conflict_policy),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      cron_schedule: Keyword.get(options, :cron_schedule, ""),
      memo: Payloads.memo(Keyword.get(options, :memo), scoped),
      search_attributes: SearchAttributes.to_proto(Keyword.get(options, :search_attributes)),
      header: Payloads.header(Keyword.get(options, :headers), connection),
      workflow_start_delay: Duration.to_proto(Keyword.get(options, :start_delay)),
      user_metadata: UserMetadata.to_proto(Keyword.get(options, :user_metadata)),
      links: Keyword.get(options, :links, []),
      versioning_override:
        Temporal.Common.VersioningOverride.to_proto(Keyword.get(options, :versioning_override)),
      priority: Keyword.get(options, :priority),
      time_skipping_config:
        Temporal.Client.TimeSkipping.config(Keyword.get(options, :time_skipping_config))
    }
  end

  defp workflow_handle(connection, workflow_id, run_id, first_execution_run_id) do
    Temporal.Client.WorkflowHandle.new(connection,
      workflow_id: workflow_id,
      run_id: run_id,
      first_execution_run_id: first_execution_run_id,
      result_run_id: run_id
    )
  end

  defp multi_operation_handles(
         connection,
         workflow_id,
         update_id,
         %WS.ExecuteMultiOperationResponse{
           responses: [
             %WS.ExecuteMultiOperationResponse.Response{
               response: {:start_workflow, %WS.StartWorkflowExecutionResponse{} = start_response}
             },
             %WS.ExecuteMultiOperationResponse.Response{
               response:
                 {:update_workflow, %WS.UpdateWorkflowExecutionResponse{} = update_response}
             }
           ]
         }
       ) do
    with {:ok, start_run_id} <- start_response_run_id(start_response),
         {:ok, update_run_id} <-
           update_response_run_id(update_response, workflow_id, update_id) do
      first_execution_run_id = if start_response.started, do: start_run_id, else: ""

      workflow_handle =
        workflow_handle(connection, workflow_id, start_run_id, first_execution_run_id)

      update_handle =
        Temporal.Client.WorkflowUpdateHandle.new(connection,
          workflow_id: workflow_id,
          run_id: update_run_id,
          update_id: update_id,
          outcome: update_response.outcome
        )

      {:ok, {workflow_handle, update_handle}}
    else
      {:error, reason} -> malformed_multi_operation_response(reason)
    end
  end

  defp multi_operation_handles(
         _connection,
         _workflow_id,
         _update_id,
         %WS.ExecuteMultiOperationResponse{responses: responses}
       ) do
    malformed_multi_operation_response(
      {:expected_start_and_update_operation_responses, responses}
    )
  end

  defp multi_operation_handles(_connection, _workflow_id, _update_id, response) do
    malformed_multi_operation_response({:unexpected_response, response})
  end

  defp start_response_run_id(%WS.StartWorkflowExecutionResponse{run_id: run_id})
       when is_binary(run_id) and run_id != "",
       do: {:ok, run_id}

  defp start_response_run_id(_response), do: {:error, :missing_start_workflow_run_id}

  defp update_response_run_id(
         %WS.UpdateWorkflowExecutionResponse{
           update_ref: %V1.UpdateRef{
             workflow_execution: %WorkflowExecution{
               workflow_id: response_workflow_id,
               run_id: run_id
             },
             update_id: response_update_id
           }
         },
         expected_workflow_id,
         expected_update_id
       ) do
    cond do
      response_workflow_id != expected_workflow_id ->
        {:error,
         {:update_workflow_id_mismatch,
          %{expected: expected_workflow_id, actual: response_workflow_id}}}

      response_update_id != expected_update_id ->
        {:error,
         {:update_id_mismatch, %{expected: expected_update_id, actual: response_update_id}}}

      not is_binary(run_id) or run_id == "" ->
        {:error, :missing_update_workflow_run_id}

      true ->
        {:ok, run_id}
    end
  end

  defp update_response_run_id(_response, _expected_workflow_id, _expected_update_id),
    do: {:error, :missing_update_workflow_execution}

  defp malformed_multi_operation_response(reason),
    do: {:error, {:malformed_execute_multi_operation_response, reason}}

  defp validate_signal_with_start_options!(options) do
    reject_eager_execution!(options, "signal_with_start")

    case Enum.find(Keyword.keys(options), &(&1 not in @signal_with_start_options)) do
      nil -> :ok
      option -> raise ArgumentError, "unsupported option #{inspect(option)} for signal_with_start"
    end
  end

  defp validate_update_with_start_options!(options) do
    unless Keyword.keyword?(options) do
      raise ArgumentError, "options for start_update_with_start must be a keyword list"
    end

    reject_eager_execution!(options, "start_update_with_start")

    case Enum.find(Keyword.keys(options), &(&1 not in @update_with_start_options)) do
      nil ->
        :ok

      option ->
        raise ArgumentError, "unsupported option #{inspect(option)} for start_update_with_start"
    end
  end

  # Neither SignalWithStart nor ExecuteMultiOperation returns an eager Workflow Task, so requesting
  # one would silently do nothing.
  defp reject_eager_execution!(options, operation) do
    if Keyword.get(options, :request_eager_execution, false) == true do
      raise ArgumentError,
            "unsupported option :request_eager_execution: #{operation} does not support eager " <>
              "Workflow execution"
    end

    :ok
  end
end
