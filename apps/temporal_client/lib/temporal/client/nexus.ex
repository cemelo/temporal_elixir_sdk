defmodule Temporal.Client.Nexus do
  @moduledoc """
  Starts and inspects Nexus Operation Executions from a client.

  A Nexus operation can be started from Workflow code with `Temporal.Workflow.start_nexus/5`, and
  — since the server grew `StartNexusOperationExecution` and its siblings — directly from a
  client, with no Workflow involved:

      nexus = Temporal.Client.nexus(client)

      {:ok, handle} =
        Nexus.start(nexus, "payments", "billing", "charge", %{amount: 500}, id: "charge-1")

      {:ok, receipt} = NexusOperationHandle.result(handle)

  Unlike a Workflow or an Activity, a Nexus operation takes exactly one input value rather than an
  argument list, matching the Nexus protocol.

  Headers here are the Nexus protocol's own `string => string` headers, not Temporal's
  payload-valued Workflow headers, and are sent verbatim.

  ## Server support

  Standalone Nexus Operations are a pre-release feature of Temporal Server 1.32 and later. An
  older server declares the RPCs without implementing them, so every call here returns
  `%GRPC.RPCError{status: 12}` ("unknown method").

  The server leaves the feature off by default; enable it with
  `nexusoperation.enableStandalone=true` in its dynamic config. The dev server in Temporal CLI
  1.10 and later, which `TestWorkflowEnvironment.create_local/1` starts, turns it on itself. For an
  older CLI pass it explicitly:

      TestWorkflowEnvironment.create_local(
        extra_args: ["--dynamic-config-value", "nexusoperation.enableStandalone=true"]
      )

  Starting a Nexus operation *from a Workflow* with `Temporal.Workflow.start_nexus/5` is
  unaffected and works against every current server.
  """

  alias Temporal.Client.{Connection, Description, Error, Interception, NexusOperationHandle}
  alias Temporal.Client.{Service, UserMetadata}
  alias Temporal.Common.{Duration, SearchAttributes, UUID}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  @id_reuse_policies %{
    allow_duplicate: :NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE,
    allow_duplicate_failed_only: :NEXUS_OPERATION_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
    reject_duplicate: :NEXUS_OPERATION_ID_REUSE_POLICY_REJECT_DUPLICATE
  }

  @id_conflict_policies %{
    fail: :NEXUS_OPERATION_ID_CONFLICT_POLICY_FAIL,
    use_existing: :NEXUS_OPERATION_ID_CONFLICT_POLICY_USE_EXISTING
  }

  @spec new(Connection.t()) :: t()
  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @doc """
  Starts a Nexus operation and returns a handle to it.

  `input` is the operation's single input value. Options:

    * `:id` — required. The operation id, which is how every later call addresses it.
    * `:schedule_to_close_timeout`, `:schedule_to_start_timeout`, `:start_to_close_timeout`
    * `:id_reuse_policy` — `:allow_duplicate` (default), `:allow_duplicate_failed_only`, or
      `:reject_duplicate`.
    * `:id_conflict_policy` — `:fail` (default) or `:use_existing`. `:use_existing` returns a
      handle to the running operation instead of erroring, which is what makes a retried start
      idempotent.
    * `:headers` — Nexus protocol headers, `string => string`.
    * `:search_attributes`, `:user_metadata`, `:request_id`, `:namespace`
    * `:completion_callbacks` — a list of Nexus operations for the server to invoke, in this
      Namespace, when this operation completes. Each is
      `[service: ..., operation: ..., task_queue: ..., source_context: term]`; the handler receives
      a `Temporal.Nexus.Completion` carrying the result and the `:source_context` value, which is
      optional and can be anything the data converter encodes. A built
      `Temporal.Api.Common.V1.Callback` is passed through. Experimental upstream.

  Routed through the `:start_nexus_operation` interception stage, so an interceptor sees the
  endpoint, service, operation, and input before any of them is converted.
  """
  @spec start(t(), String.t(), String.t(), String.t(), term(), keyword()) ::
          {:ok, NexusOperationHandle.t()} | {:error, term()}
  def start(client, endpoint, service, operation, input, options \\ []) do
    stage_input = %{
      endpoint: to_string(endpoint),
      service: to_string(service),
      operation: to_string(operation),
      input: input,
      options: options
    }

    Interception.call(client.connection, :start_nexus_operation, stage_input, fn stage_input ->
      do_start(client, stage_input)
    end)
  end

  defp do_start(client, stage_input) do
    %{endpoint: endpoint, service: service, operation: operation, options: options} = stage_input
    id = Keyword.fetch!(options, :id)

    connection =
      client.connection
      |> Connection.for_namespace(options)
      |> Connection.with_serialization_context(
        nexus_endpoint: endpoint,
        nexus_service: service,
        nexus_operation: operation
      )

    request = %WS.StartNexusOperationExecutionRequest{
      namespace: connection.namespace,
      identity: client.connection.identity,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0),
      operation_id: id,
      endpoint: endpoint,
      service: service,
      operation: operation,
      schedule_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_close_timeout)),
      schedule_to_start_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_start_timeout)),
      start_to_close_timeout: Duration.to_proto(Keyword.get(options, :start_to_close_timeout)),
      input: Connection.encode_one(connection, stage_input.input),
      id_reuse_policy:
        policy!(@id_reuse_policies, Keyword.get(options, :id_reuse_policy, :allow_duplicate)),
      id_conflict_policy:
        policy!(@id_conflict_policies, Keyword.get(options, :id_conflict_policy, :fail)),
      search_attributes: SearchAttributes.to_proto(Keyword.get(options, :search_attributes)),
      nexus_header: Temporal.Common.NexusHeader.normalize(Keyword.get(options, :headers)),
      user_metadata: UserMetadata.to_proto(Keyword.get(options, :user_metadata)),
      completion_callbacks:
        options
        |> Keyword.get(:completion_callbacks, [])
        |> Enum.map(&completion_callback(&1, connection))
    }

    with {:ok, response} <-
           rpc(client, :start_nexus_operation_execution, request, options, operation_id: id) do
      {:ok,
       NexusOperationHandle.new(client.connection, id,
         run_id: response.run_id,
         endpoint: endpoint,
         service: service,
         operation: operation
       )}
    end
  end

  # `connection` carries the source operation's serialization context, which is what the source
  # context value belongs to.
  defp completion_callback(%Temporal.Api.Common.V1.Callback{} = callback, _connection),
    do: callback

  defp completion_callback(fields, connection) when is_list(fields) or is_map(fields) do
    fields = Map.new(fields)

    for key <- [:service, :operation, :task_queue] do
      unless is_binary(Map.get(fields, key)) and Map.get(fields, key) != "" do
        raise ArgumentError,
              "a completion callback needs :service, :operation and :task_queue, got: " <>
                inspect(fields)
      end
    end

    source_context =
      case Map.fetch(fields, :source_context) do
        {:ok, value} -> Connection.encode_one(connection, value)
        :error -> nil
      end

    %Temporal.Api.Common.V1.Callback{
      variant:
        {:nexus_handler,
         %Temporal.Api.Common.V1.Callback.NexusHandler{
           task_queue_name: fields.task_queue,
           service: fields.service,
           operation: fields.operation,
           source_context: source_context
         }}
    }
  end

  @doc """
  A handle to an existing operation.

  `:run_id` narrows to one run; without it the handle addresses the operation's latest run.
  `:endpoint`, `:service`, and `:operation` are optional and only used to enrich a failure and to
  scope payload conversion — the server addresses the operation by id alone.
  """
  @spec get_handle(t(), String.t(), keyword()) :: NexusOperationHandle.t()
  def get_handle(client, operation_id, options \\ []),
    do: NexusOperationHandle.new(client.connection, operation_id, options)

  @doc """
  Lists one page of Nexus Operation Executions matching a visibility query.

  Each entry is a `Temporal.Client.Description.NexusOperation` with its search attributes typed;
  `:next_page_token` is unchanged so it can be followed manually, and `:raw` holds the untouched
  response. Prefer `stream/3`, which follows the token for you.
  """
  @spec list(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def list(client, query \\ "", options \\ []) do
    Interception.call(
      client.connection,
      :list_nexus_operations,
      %{query: query, options: options},
      fn input ->
        connection = Connection.for_namespace(client.connection, input.options)

        request = %WS.ListNexusOperationExecutionsRequest{
          namespace: connection.namespace,
          page_size: Keyword.get(input.options, :page_size, 100),
          next_page_token: Keyword.get(input.options, :next_page_token, <<>>),
          query: input.query
        }

        with {:ok, response} <-
               rpc(client, :list_nexus_operation_executions, request, input.options) do
          {:ok,
           %{
             operations:
               response
               |> Map.get(:operations)
               |> List.wrap()
               |> Enum.map(fn info ->
                 scoped =
                   Connection.with_serialization_context(connection,
                     nexus_endpoint: Map.get(info, :endpoint),
                     nexus_service: Map.get(info, :service),
                     nexus_operation: Map.get(info, :operation)
                   )

                 Description.NexusOperation.from_proto(info, scoped)
               end),
             next_page_token: Map.get(response, :next_page_token),
             raw: response
           }}
        end
      end
    )
  end

  @doc """
  Streams every matching Nexus Operation Execution, following pagination tokens.

  Lazy: pages are fetched only as entries are demanded. A failed page raises, because a `Stream`
  has no error channel — use `list/3` when you need to handle paging errors yourself.
  """
  @spec stream(t(), String.t(), keyword()) :: Enumerable.t()
  def stream(client, query \\ "", options \\ []) do
    Stream.resource(
      fn -> {:start, <<>>} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          case list(client, query, Keyword.put(options, :next_page_token, token)) do
            {:ok, %{operations: entries, next_page_token: next}} ->
              {entries, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Temporal Nexus Operation Executions failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc "Counts Nexus Operation Executions, as `%{count: integer, ..., raw: response}`."
  @spec count(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def count(client, query \\ "", options \\ []) do
    Interception.call(
      client.connection,
      :count_nexus_operations,
      %{query: query, options: options},
      fn input ->
        request = %WS.CountNexusOperationExecutionsRequest{
          namespace: Keyword.get(input.options, :namespace, client.connection.namespace),
          query: input.query
        }

        with {:ok, response} <-
               rpc(client, :count_nexus_operation_executions, request, input.options) do
          {:ok, Description.count(response)}
        end
      end
    )
  end

  defp policy!(policies, policy) do
    case Map.fetch(policies, policy) do
      {:ok, value} ->
        value

      :error ->
        raise ArgumentError,
              "expected one of #{inspect(Map.keys(policies))}, got: #{inspect(policy)}"
    end
  end

  defp rpc(client, name, request, options, context \\ []) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(Keyword.merge([kind: :nexus], context))
  end
end
