defmodule Temporal.Client.Schedule.Spec do
  @moduledoc """
  Idiomatic conversion between Schedule options and their generated protobuf messages.

  Callers describe a Schedule with keyword lists and Elixir values — `DateTime`s, duration tuples,
  ranges — instead of assembling `Google.Protobuf.Timestamp`, `Google.Protobuf.Duration`, and
  `Temporal.Api.Schedule.V1.*` structs by hand. Every conversion is reversible, so a Schedule read
  back from the server can be edited as plain data and written again.

  Already-built protobuf structs pass through untouched, so an option the conversion does not
  cover can always be supplied directly.
  """

  alias Temporal.Api.Common.V1.WorkflowType
  alias Temporal.Api.Schedule.V1

  alias Temporal.Common.{Duration, Payloads, RetryPolicy, UUID}
  alias Temporal.Common.SearchAttributes, as: SearchAttributeConverter
  alias Temporal.Client.{Connection, UserMetadata}
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflow.V1.NewWorkflowExecutionInfo

  @doc """
  Builds a `Schedule` from `:spec`, `:action`, `:policies`, and `:state` options.

  Passing a `Temporal.Api.Schedule.V1.Schedule` returns it unchanged.
  """
  @spec to_proto(V1.Schedule.t() | keyword() | map(), Connection.t(), keyword()) ::
          V1.Schedule.t()
  def to_proto(schedule, connection, options \\ [])

  def to_proto(%V1.Schedule{} = schedule, _connection, _options), do: schedule

  def to_proto(schedule, connection, options) when is_list(schedule) or is_map(schedule) do
    schedule = normalize(schedule)

    %V1.Schedule{
      spec: spec(Map.get(schedule, :spec)),
      action: action(Map.get(schedule, :action), connection, options),
      policies: policies(Map.get(schedule, :policies)),
      state: state(Map.get(schedule, :state))
    }
  end

  @doc """
  Converts a `Schedule` back to the keyword-friendly shape `to_proto/3` accepts.

  This is what makes read-modify-write updates workable: describe the change against plain data
  rather than against protobuf structs.
  """
  @spec from_proto(nil | V1.Schedule.t()) :: map()
  def from_proto(nil), do: %{}

  def from_proto(%V1.Schedule{} = schedule) do
    %{
      spec: spec_from_proto(schedule.spec),
      action: schedule.action,
      policies: policies_from_proto(schedule.policies),
      state: state_from_proto(schedule.state)
    }
  end

  # -- spec ------------------------------------------------------------------

  defp spec(nil), do: nil
  defp spec(%V1.ScheduleSpec{} = spec), do: spec

  defp spec(spec) do
    spec = normalize(spec)

    %V1.ScheduleSpec{
      calendar: Enum.map(list(spec, :calendars), &calendar/1),
      structured_calendar: Enum.map(list(spec, :structured_calendars), &structured_calendar/1),
      cron_string: Enum.map(list(spec, :cron_strings), &to_string/1),
      interval: Enum.map(list(spec, :intervals), &interval/1),
      exclude_structured_calendar:
        Enum.map(list(spec, :exclude_calendars), &structured_calendar/1),
      start_time: timestamp(Map.get(spec, :start_time)),
      end_time: timestamp(Map.get(spec, :end_time)),
      jitter: duration(Map.get(spec, :jitter)),
      timezone_name: string(Map.get(spec, :timezone))
    }
  end

  @doc """
  Converts a `ScheduleSpec` back to the keyword-friendly shape `to_proto/3` accepts.

  Public because a Schedule *summary* — what `Temporal.Client.Schedule.list/2` returns — carries a
  bare spec rather than a whole Schedule, and it deserves the same plain-data treatment.
  """
  @spec spec_from_proto(nil | V1.ScheduleSpec.t()) :: map()
  def spec_from_proto(nil), do: %{}

  def spec_from_proto(%V1.ScheduleSpec{} = spec) do
    %{
      calendars: spec.calendar,
      structured_calendars: spec.structured_calendar,
      cron_strings: spec.cron_string,
      intervals: Enum.map(spec.interval, &interval_from_proto/1),
      exclude_calendars: spec.exclude_structured_calendar,
      start_time: datetime(spec.start_time),
      end_time: datetime(spec.end_time),
      jitter: milliseconds(spec.jitter),
      timezone: spec.timezone_name
    }
  end

  defp calendar(%V1.CalendarSpec{} = calendar), do: calendar

  defp calendar(fields) do
    fields = normalize(fields)

    %V1.CalendarSpec{
      second: string(Map.get(fields, :second)),
      minute: string(Map.get(fields, :minute)),
      hour: string(Map.get(fields, :hour)),
      day_of_month: string(Map.get(fields, :day_of_month)),
      month: string(Map.get(fields, :month)),
      year: string(Map.get(fields, :year)),
      day_of_week: string(Map.get(fields, :day_of_week)),
      comment: string(Map.get(fields, :comment))
    }
  end

  defp structured_calendar(%V1.StructuredCalendarSpec{} = calendar), do: calendar

  defp structured_calendar(fields) do
    fields = normalize(fields)

    %V1.StructuredCalendarSpec{
      second: ranges(Map.get(fields, :second)),
      minute: ranges(Map.get(fields, :minute)),
      hour: ranges(Map.get(fields, :hour)),
      day_of_month: ranges(Map.get(fields, :day_of_month)),
      month: ranges(Map.get(fields, :month)),
      year: ranges(Map.get(fields, :year)),
      day_of_week: ranges(Map.get(fields, :day_of_week)),
      comment: string(Map.get(fields, :comment))
    }
  end

  @doc false
  # A range accepts an integer, an Elixir `Range`, `{first, last}`, `{first, last, step}`, or a
  # list of any of those.
  def ranges(nil), do: []
  def ranges(values) when is_list(values), do: Enum.map(values, &range/1)
  def ranges(value), do: [range(value)]

  defp range(%V1.Range{} = range), do: range
  defp range(value) when is_integer(value), do: %V1.Range{start: value, end: value, step: 1}

  defp range(first..last//step),
    do: %V1.Range{start: first, end: last, step: max(step, 1)}

  defp range({first, last}), do: %V1.Range{start: first, end: last, step: 1}
  defp range({first, last, step}), do: %V1.Range{start: first, end: last, step: step}

  defp interval(%V1.IntervalSpec{} = interval), do: interval

  defp interval(every) when not is_list(every) and not is_map(every),
    do: %V1.IntervalSpec{interval: duration(every)}

  defp interval(fields) do
    fields = normalize(fields)

    %V1.IntervalSpec{
      interval: duration(Map.get(fields, :every)),
      phase: duration(Map.get(fields, :offset))
    }
  end

  defp interval_from_proto(%V1.IntervalSpec{} = interval),
    do: %{every: milliseconds(interval.interval), offset: milliseconds(interval.phase)}

  # -- action ----------------------------------------------------------------

  defp action(nil, _connection, _options), do: nil
  defp action(%V1.ScheduleAction{} = action, _connection, _options), do: action

  defp action(action, connection, options) do
    action = normalize(action)
    workflow = Map.fetch!(action, :workflow)
    workflow_id = Map.get(action, :id) || UUID.v4()
    type = workflow_type(workflow)
    task_queue = to_string(Map.fetch!(action, :task_queue))

    scoped =
      Connection.with_serialization_context(connection,
        workflow_id: workflow_id,
        workflow_type: type,
        task_queue: task_queue
      )

    info = %NewWorkflowExecutionInfo{
      workflow_id: workflow_id,
      workflow_type: %WorkflowType{name: type},
      task_queue: %TaskQueue{name: task_queue},
      input: Connection.encode(scoped, Map.get(action, :args, [])),
      workflow_execution_timeout: duration(Map.get(action, :execution_timeout)),
      workflow_run_timeout: duration(Map.get(action, :run_timeout)),
      workflow_task_timeout: duration(Map.get(action, :task_timeout)),
      retry_policy: RetryPolicy.to_proto(Map.get(action, :retry_policy)),
      memo: Payloads.memo(Map.get(action, :memo), scoped),
      search_attributes: SearchAttributeConverter.to_proto(Map.get(action, :search_attributes)),
      header: Temporal.Common.Payloads.header(Map.get(action, :headers), connection),
      priority: Map.get(action, :priority),
      user_metadata: UserMetadata.to_proto(Map.get(action, :user_metadata))
    }

    _ = options
    %V1.ScheduleAction{action: {:start_workflow, info}}
  end

  defp workflow_type(module) when is_atom(module) do
    if function_exported?(module, :__temporal_workflow_type__, 0),
      do: module.__temporal_workflow_type__(),
      else: inspect(module)
  end

  defp workflow_type(name), do: to_string(name)

  # -- policies and state ----------------------------------------------------

  defp policies(nil), do: nil
  defp policies(%V1.SchedulePolicies{} = policies), do: policies

  defp policies(fields) do
    fields = normalize(fields)

    %V1.SchedulePolicies{
      overlap_policy: Map.get(fields, :overlap_policy, :SCHEDULE_OVERLAP_POLICY_UNSPECIFIED),
      catchup_window: duration(Map.get(fields, :catchup_window)),
      pause_on_failure: Map.get(fields, :pause_on_failure, false),
      keep_original_workflow_id: Map.get(fields, :keep_original_workflow_id, false)
    }
  end

  defp policies_from_proto(nil), do: %{}

  defp policies_from_proto(%V1.SchedulePolicies{} = policies) do
    %{
      overlap_policy: policies.overlap_policy,
      catchup_window: milliseconds(policies.catchup_window),
      pause_on_failure: policies.pause_on_failure,
      keep_original_workflow_id: policies.keep_original_workflow_id
    }
  end

  defp state(nil), do: nil
  defp state(%V1.ScheduleState{} = state), do: state

  defp state(fields) do
    fields = normalize(fields)
    remaining = Map.get(fields, :remaining_actions)

    %V1.ScheduleState{
      notes: string(Map.get(fields, :note)),
      paused: Map.get(fields, :paused, false),
      # `limited_actions` is derivable: a remaining-action budget is what makes a Schedule limited.
      limited_actions: Map.get(fields, :limited_actions, is_integer(remaining)),
      remaining_actions: remaining || 0
    }
  end

  defp state_from_proto(nil), do: %{}

  defp state_from_proto(%V1.ScheduleState{} = state) do
    %{
      note: state.notes,
      paused: state.paused,
      limited_actions: state.limited_actions,
      remaining_actions: if(state.limited_actions, do: state.remaining_actions)
    }
  end

  @doc "Builds a backfill request from `:start_time`, `:end_time`, and `:overlap_policy`."
  @spec backfill(V1.BackfillRequest.t() | keyword() | map()) :: V1.BackfillRequest.t()
  def backfill(%V1.BackfillRequest{} = request), do: request

  def backfill(fields) do
    fields = normalize(fields)

    %V1.BackfillRequest{
      start_time: timestamp(Map.fetch!(fields, :start_time)),
      end_time: timestamp(Map.fetch!(fields, :end_time)),
      overlap_policy: Map.get(fields, :overlap_policy, :SCHEDULE_OVERLAP_POLICY_UNSPECIFIED)
    }
  end

  @doc "Converts a `DateTime` (or an existing timestamp) to a protobuf timestamp."
  @spec timestamp!(DateTime.t() | Google.Protobuf.Timestamp.t()) :: Google.Protobuf.Timestamp.t()
  def timestamp!(value), do: timestamp(value)

  # -- shared helpers --------------------------------------------------------

  defp normalize(value) when is_map(value) and not is_struct(value), do: value
  defp normalize(value) when is_list(value), do: Map.new(value)
  defp normalize(value), do: value

  defp list(fields, key), do: fields |> Map.get(key, []) |> List.wrap()

  defp timestamp(nil), do: nil
  defp timestamp(%Google.Protobuf.Timestamp{} = timestamp), do: timestamp

  defp timestamp(%DateTime{} = datetime) do
    nanoseconds = DateTime.to_unix(datetime, :nanosecond)

    %Google.Protobuf.Timestamp{
      seconds: div(nanoseconds, 1_000_000_000),
      nanos: rem(nanoseconds, 1_000_000_000)
    }
  end

  defp datetime(nil), do: nil

  defp datetime(%Google.Protobuf.Timestamp{seconds: seconds, nanos: nanos}),
    do: DateTime.from_unix!(seconds * 1_000_000_000 + nanos, :nanosecond)

  defp duration(nil), do: nil
  defp duration(value), do: Duration.to_proto(value)

  defp milliseconds(nil), do: nil
  defp milliseconds(duration), do: Duration.to_milliseconds(duration)

  defp string(nil), do: ""
  defp string(value), do: to_string(value)
end
