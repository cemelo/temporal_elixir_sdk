defmodule Temporal.Client.Activity do
  @moduledoc "Starts and lists standalone Activity Executions."

  alias Temporal.Client.{Connection, Description, EagerDispatch, Error, Interception}
  alias Temporal.Client.{Options, Service}
  alias Temporal.Client.UserMetadata
  alias Temporal.Common.{Duration, RetryPolicy, UUID}
  alias Temporal.Api.Common.V1.ActivityType
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Temporal.Client.Connection.t()}

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @doc """
  Starts a standalone Activity Execution.

  Routed through the `:start_activity` interception stage: an interceptor sees the Activity type,
  arguments, and options before any of them is converted to protobuf.

  `request_eager_execution: true` asks the server to return the first Activity Task inline, so a
  Worker in this VM runs it without a Task Queue round trip. The flag is sent only when such a
  Worker has a free Activity slot; otherwise the Activity starts normally.
  """
  def start(client, activity, args \\ [], options) do
    input = %{
      activity_type: Options.activity_type(activity),
      args: args,
      options: options
    }

    Interception.call(client.connection, :start_activity, input, &do_start(client, &1))
  end

  defp do_start(client, input) do
    %{args: args, options: options} = input
    id = Keyword.fetch!(options, :id)
    task_queue = to_string(Keyword.fetch!(options, :task_queue))
    connection = Connection.for_namespace(client.connection, options)

    scoped =
      Connection.with_serialization_context(connection,
        activity_id: id,
        activity_type: input.activity_type,
        task_queue: task_queue
      )

    request = %WS.StartActivityExecutionRequest{
      namespace: connection.namespace,
      identity: connection.identity,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0),
      activity_id: id,
      activity_type: %ActivityType{name: input.activity_type},
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      schedule_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_close_timeout)),
      schedule_to_start_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_start_timeout)),
      start_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :start_to_close_timeout, {10, :minute})),
      heartbeat_timeout: Duration.to_proto(Keyword.get(options, :heartbeat_timeout)),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      input: Connection.encode(scoped, args),
      id_reuse_policy:
        Keyword.get(options, :id_reuse_policy, :ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE),
      id_conflict_policy:
        Keyword.get(options, :id_conflict_policy, :ACTIVITY_ID_CONFLICT_POLICY_FAIL),
      search_attributes:
        Temporal.Common.SearchAttributes.to_proto(Keyword.get(options, :search_attributes)),
      header: Temporal.Common.Payloads.header(Keyword.get(options, :headers), connection),
      user_metadata: UserMetadata.to_proto(Keyword.get(options, :user_metadata)),
      priority: Keyword.get(options, :priority),
      completion_callbacks: Keyword.get(options, :completion_callbacks, []),
      links: Keyword.get(options, :links, []),
      on_conflict_options: Keyword.get(options, :on_conflict_options),
      start_delay: Duration.to_proto(Keyword.get(options, :start_delay))
    }

    # Eager start is only requested when a Worker in this VM holds a free Activity slot for the
    # Task Queue, because a task the server returns inline is never redelivered through the queue.
    reservation =
      if Keyword.get(options, :request_eager_execution, false) do
        EagerDispatch.reserve_activity(options, connection.namespace, task_queue)
      end

    request = %WS.StartActivityExecutionRequest{
      request
      | request_eager_execution: reservation != nil
    }

    case rpc(client, :start_activity_execution, request, options, activity_id: id) do
      {:ok, response} ->
        EagerDispatch.settle(reservation, Map.get(response, :eager_activity_task))

        {:ok,
         Temporal.Client.ActivityHandle.new(client.connection, id, response.run_id,
           activity_type: input.activity_type,
           task_queue: task_queue
         )}

      error ->
        EagerDispatch.settle(reservation, nil)
        error
    end
  end

  @doc """
  Lists one page of standalone Activity Executions.

  Each entry is a `Temporal.Client.Description.ActivityExecution` with its search attributes typed;
  `:next_page_token` is unchanged and `:raw` holds the untouched response.
  """
  @spec list(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def list(client, query \\ "", options \\ []) do
    Interception.call(client.connection, :list_activities, %{query: query, options: options}, fn
      input ->
        connection = Connection.for_namespace(client.connection, input.options)

        request = %WS.ListActivityExecutionsRequest{
          namespace: connection.namespace,
          page_size: Keyword.get(input.options, :page_size, 100),
          next_page_token: Keyword.get(input.options, :next_page_token, <<>>),
          query: input.query
        }

        with {:ok, response} <- rpc(client, :list_activity_executions, request, input.options) do
          {:ok,
           %{
             executions:
               response
               |> Map.get(:executions)
               |> List.wrap()
               |> Enum.map(fn info ->
                 task_queue = Map.get(info, :task_queue)

                 scoped =
                   Connection.with_serialization_context(connection,
                     activity_id: Map.get(info, :activity_id),
                     activity_type: Map.get(info, :activity_type) && info.activity_type.name,
                     task_queue: if(task_queue == "", do: nil, else: task_queue)
                   )

                 Description.ActivityExecution.from_proto(info, scoped)
               end),
             next_page_token: Map.get(response, :next_page_token),
             raw: response
           }}
        end
    end)
  end

  @doc """
  Streams every matching standalone Activity Execution, following pagination tokens.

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
            {:ok, %{executions: entries, next_page_token: next}} ->
              {entries, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Temporal Activity Executions failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc "Counts standalone Activity Executions, as `%{count: integer, ..., raw: response}`."
  @spec count(t(), String.t(), keyword()) :: {:ok, map()} | {:error, term()}
  def count(client, query \\ "", options \\ []) do
    Interception.call(client.connection, :count_activities, %{query: query, options: options}, fn
      input ->
        request = %WS.CountActivityExecutionsRequest{
          namespace: Keyword.get(input.options, :namespace, client.connection.namespace),
          query: input.query
        }

        with {:ok, response} <- rpc(client, :count_activity_executions, request, input.options) do
          {:ok, Description.count(response)}
        end
    end)
  end

  @doc """
  A handle to an existing standalone Activity Execution.

  `:activity_type` and `:task_queue` are optional and only used to scope payload conversion. Supply
  them when a payload codec selects a key from them, so a handle built here converts under the same
  context `start/4` encoded with; the server addresses the Activity by id alone.
  """
  def get_handle(client, activity_id, run_id \\ "", options \\ []),
    do: Temporal.Client.ActivityHandle.new(client.connection, activity_id, run_id, options)

  defp rpc(client, name, request, options, context \\ []) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(Keyword.merge([kind: :activity], context))
  end
end
