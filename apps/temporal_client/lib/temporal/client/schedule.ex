defmodule Temporal.Client.Schedule do
  @moduledoc """
  Creates, lists, and obtains handles for Temporal Schedules.

  Schedules are described with keyword lists rather than generated protobuf structs; see
  `Temporal.Client.Schedule.Spec` for the accepted shape. A `Temporal.Api.Schedule.V1.Schedule`
  is still accepted verbatim.

      Schedule.create(client, "nightly-report",
        spec: [intervals: [{24, :hour}], timezone: "Europe/Lisbon"],
        action: [workflow: ReportWorkflow, args: [:daily], task_queue: "reports"],
        policies: [overlap_policy: :SCHEDULE_OVERLAP_POLICY_SKIP]
      )
  """

  alias Temporal.Client.{Connection, Description, Error, Interception, Service}
  alias Temporal.Client.Schedule.Spec
  alias Temporal.Common.{Payloads, SearchAttributes, UUID}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @doc """
  Creates a Schedule and returns a handle to it.

  `schedule` is either the keyword shape `Temporal.Client.Schedule.Spec` accepts or a generated
  `Schedule` message.

  Routed through the `:create_schedule` interception stage, so an interceptor sees the schedule
  before it is converted — the keyword spec, the id, and the options as the caller passed them.
  """
  def create(client, schedule_id, schedule, options \\ []) do
    input = %{schedule_id: schedule_id, schedule: schedule, options: options}

    Interception.call(client.connection, :create_schedule, input, fn input ->
      do_create(client, input)
    end)
  end

  defp do_create(client, input) do
    %{schedule_id: schedule_id, options: options} = input
    connection = Connection.for_namespace(client.connection, options)
    schedule = Spec.to_proto(input.schedule, connection, options)

    initial_patch =
      case {Keyword.get(options, :initial_patch),
            Keyword.get(options, :trigger_immediately, false)} do
        {nil, true} ->
          %Temporal.Api.Schedule.V1.SchedulePatch{
            trigger_immediately: %Temporal.Api.Schedule.V1.TriggerImmediatelyRequest{}
          }

        {patch, _} ->
          patch
      end

    request = %WS.CreateScheduleRequest{
      namespace: connection.namespace,
      schedule_id: schedule_id,
      schedule: schedule,
      identity: connection.identity,
      request_id: Keyword.get_lazy(options, :request_id, &UUID.v4/0),
      initial_patch: initial_patch,
      memo: Payloads.memo(Keyword.get(options, :memo), connection),
      search_attributes: SearchAttributes.to_proto(Keyword.get(options, :search_attributes))
    }

    with {:ok, _} <- rpc(client, :create_schedule, request, options, schedule_id: schedule_id) do
      {:ok, Temporal.Client.ScheduleHandle.new(client.connection, schedule_id)}
    end
  end

  def get_handle(client, schedule_id),
    do: Temporal.Client.ScheduleHandle.new(client.connection, schedule_id)

  @doc """
  Lists one page of Schedules.

  Each entry is a `Temporal.Client.Description.ScheduleEntry` with its memo decoded through the
  connection's codec chain and its search attributes typed. `:next_page_token` is unchanged so
  manual paging still works; prefer `stream/2`, which follows it for you.
  """
  @spec list(t(), keyword()) :: {:ok, map()} | {:error, term()}
  def list(client, options \\ []) do
    connection = Connection.for_namespace(client.connection, options)

    request = %WS.ListSchedulesRequest{
      namespace: connection.namespace,
      maximum_page_size: Keyword.get(options, :page_size, 100),
      next_page_token: Keyword.get(options, :next_page_token, <<>>),
      query: Keyword.get(options, :query, "")
    }

    with {:ok, response} <- rpc(client, :list_schedules, request, options) do
      {:ok,
       %{
         schedules:
           response
           |> Map.get(:schedules)
           |> List.wrap()
           |> Enum.map(&Description.ScheduleEntry.from_proto(&1, connection)),
         next_page_token: Map.get(response, :next_page_token),
         raw: response
       }}
    end
  end

  @doc """
  Streams every Schedule, following pagination tokens as the stream is consumed.

  The stream is lazy: pages are fetched only as entries are demanded, so `Enum.take/2` over a
  large namespace fetches one page. A failed page raises, because a `Stream` has no error channel.
  """
  @spec stream(t(), keyword()) :: Enumerable.t()
  def stream(client, options \\ []) do
    Stream.resource(
      fn -> {:start, <<>>} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          case list(client, Keyword.put(options, :next_page_token, token)) do
            {:ok, %{schedules: entries, next_page_token: next}} ->
              {entries, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Temporal Schedules failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc "Counts Schedules matching a visibility query, as `%{count: integer, ..., raw: response}`."
  @spec count(t(), keyword()) :: {:ok, map()} | {:error, term()}
  def count(client, options \\ []) do
    request = %WS.CountSchedulesRequest{
      namespace: namespace(client, options),
      query: Keyword.get(options, :query, "")
    }

    with {:ok, response} <- rpc(client, :count_schedules, request, options) do
      {:ok, Description.count(response)}
    end
  end

  @doc """
  Lists the times a Schedule would run inside a window.

  Accepts `:start_time` and `:end_time` as `DateTime`s, or a generated request message.
  """
  def matching_times(client, request, options \\ [])

  def matching_times(client, fields, options) when is_list(fields) do
    request = %WS.ListScheduleMatchingTimesRequest{
      namespace: namespace(client, fields),
      schedule_id: Keyword.fetch!(fields, :schedule_id),
      start_time: Spec.timestamp!(Keyword.fetch!(fields, :start_time)),
      end_time: Spec.timestamp!(Keyword.fetch!(fields, :end_time))
    }

    rpc(client, :list_schedule_matching_times, request, options)
  end

  def matching_times(client, request, options),
    do: rpc(client, :list_schedule_matching_times, request, options)

  def rpc(client, name, request, options \\ [], context \\ []) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(Keyword.merge([kind: :schedule], context))
  end

  defp namespace(client, options),
    do: Keyword.get(options, :namespace, client.connection.namespace)
end
