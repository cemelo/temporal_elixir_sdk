defmodule Temporal.Client.ScheduleHandle do
  @moduledoc "A durable reference to a Temporal Schedule."

  alias Temporal.Client.Schedule.Spec
  alias Temporal.Client.{Connection, Description, Error, Service}
  alias Temporal.Common.SearchAttributes
  alias Temporal.Api.Schedule.V1.{SchedulePatch, TriggerImmediatelyRequest}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection, :schedule_id]
  defstruct [:connection, :schedule_id]

  @type t :: %__MODULE__{}

  def new(connection, schedule_id),
    do: %__MODULE__{connection: connection, schedule_id: schedule_id}

  @doc """
  Describes the Schedule.

  Returns a `Temporal.Client.Description.Schedule`: the Schedule itself as the plain data
  `Temporal.Client.Schedule.Spec` accepts, its memo decoded through the connection's codec chain,
  and its search attributes typed. The untouched response stays available as `:raw`.
  """
  @spec describe(t(), keyword()) :: {:ok, Description.Schedule.t()} | {:error, term()}
  def describe(handle, options \\ []) do
    connection = Connection.for_namespace(handle.connection, options)

    request = %WS.DescribeScheduleRequest{
      namespace: connection.namespace,
      schedule_id: handle.schedule_id
    }

    with {:ok, response} <- rpc(handle, :describe_schedule, request, options) do
      {:ok, Description.Schedule.from_proto(response, handle.schedule_id, connection)}
    end
  end

  def delete(handle, options \\ []) do
    request = %WS.DeleteScheduleRequest{
      namespace: namespace(handle, options),
      schedule_id: handle.schedule_id,
      identity: handle.connection.identity
    }

    rpc(handle, :delete_schedule, request, options)
  end

  def pause(handle, note \\ "", options \\ []),
    do: patch(handle, %SchedulePatch{pause: note}, options)

  def unpause(handle, note \\ "", options \\ []),
    do: patch(handle, %SchedulePatch{unpause: note}, options)

  @doc """
  Sets the Schedule's time-skipping configuration.

  Takes the options `Temporal.Client.TimeSkipping.config/1` accepts. Experimental upstream.
  """
  def set_time_skipping(handle, config, options \\ []) do
    patch(
      handle,
      %SchedulePatch{time_skipping_config: Temporal.Client.TimeSkipping.config(config)},
      options
    )
  end

  def trigger(handle, options \\ []) do
    patch(
      handle,
      %SchedulePatch{
        trigger_immediately: %TriggerImmediatelyRequest{
          overlap_policy:
            Keyword.get(options, :overlap_policy, :SCHEDULE_OVERLAP_POLICY_UNSPECIFIED)
        }
      },
      options
    )
  end

  @doc """
  Backfills a Schedule over one or more time windows.

  Each entry is either a `BackfillRequest` or the keyword shape `Temporal.Client.Schedule.Spec`
  accepts: `:start_time`, `:end_time`, and an optional `:overlap_policy`.
  """
  def backfill(handle, backfills, options \\ []) do
    backfills =
      if is_list(backfills) and Keyword.keyword?(backfills),
        do: [backfills],
        else: List.wrap(backfills)

    requests = Enum.map(backfills, &Spec.backfill/1)
    patch(handle, %SchedulePatch{backfill_request: requests}, options)
  end

  @doc """
  Updates a Schedule.

  Pass a replacement Schedule, or a function for a read-modify-write update. The function receives
  the Schedule as plain data (see `Temporal.Client.Schedule.Spec.from_proto/1`) alongside the
  describe response, and returns the replacement. Returning `:no_update` leaves the Schedule
  untouched and skips the RPC, which is how a conditional update avoids clobbering a concurrent
  change.

      ScheduleHandle.update(handle, fn %{schedule: schedule} ->
        put_in(schedule.state.paused, true)
      end)
  """
  def update(handle, schedule, options \\ [])

  def update(handle, updater, options) when is_function(updater, 1) do
    with {:ok, description} <- describe(handle, options) do
      input = %{
        schedule: description.schedule,
        proto: Map.get(description.raw, :schedule),
        info: description.info,
        memo: description.memo,
        search_attributes: description.search_attributes,
        conflict_token: description.conflict_token
      }

      case updater.(input) do
        :no_update ->
          {:ok, :no_update}

        updated ->
          options =
            case input.conflict_token do
              token when is_binary(token) -> Keyword.put_new(options, :conflict_token, token)
              _token -> options
            end

          do_update(handle, updated, options)
      end
    end
  end

  def update(handle, schedule, options), do: do_update(handle, schedule, options)

  defp do_update(handle, schedule, options) do
    connection = Connection.for_namespace(handle.connection, options)

    request = %WS.UpdateScheduleRequest{
      namespace: connection.namespace,
      schedule_id: handle.schedule_id,
      schedule: Spec.to_proto(schedule, connection, options),
      identity: connection.identity,
      request_id: Keyword.get(options, :request_id, ""),
      search_attributes: SearchAttributes.to_proto(Keyword.get(options, :search_attributes)),
      conflict_token: Keyword.get(options, :conflict_token, <<>>)
    }

    rpc(handle, :update_schedule, request, options)
  end

  def patch(handle, patch, options \\ []) do
    request = %WS.PatchScheduleRequest{
      namespace: namespace(handle, options),
      schedule_id: handle.schedule_id,
      patch: patch,
      identity: handle.connection.identity,
      request_id: Keyword.get(options, :request_id, "")
    }

    rpc(handle, :patch_schedule, request, options)
  end

  defp namespace(handle, options),
    do: Keyword.get(options, :namespace, handle.connection.namespace)

  defp rpc(handle, name, request, options) do
    handle.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :schedule, schedule_id: handle.schedule_id)
  end
end
