defmodule Temporal.Client.Description do
  @moduledoc """
  Decoded read models for the client's describe, list, and count paths.

  Every read path used to hand back the generated protobuf message verbatim. That is lossless but
  not *readable*: a memo is codec-encoded on the way out and was never decoded on the way back, so
  a caller running an encryption codec got ciphertext out of `describe/2` — the one place the value
  is supposed to be legible again. Search attributes had the same problem in reverse, arriving as
  JSON payloads rather than the typed values `Temporal.Common.SearchAttributes` already knows how
  to read.

  The structs here decode what the SDK owns and keep everything else reachable through `:raw`, so
  no field the server sends becomes unavailable — including fields added by a server newer than
  this SDK.

  Timestamps become `DateTime`s and durations become milliseconds, matching how the same values are
  accepted on the way in.
  """

  alias Temporal.Client.Connection
  alias Temporal.Common.{Duration, FailureConverter, Payloads, SearchAttributes}

  @doc "A `Google.Protobuf.Timestamp` as a `DateTime`, or `nil`."
  @spec datetime(nil | Google.Protobuf.Timestamp.t()) :: nil | DateTime.t()
  def datetime(nil), do: nil

  def datetime(%Google.Protobuf.Timestamp{seconds: seconds, nanos: nanos}),
    do: DateTime.from_unix!(seconds * 1_000_000_000 + nanos, :nanosecond)

  @doc "A `Google.Protobuf.Duration` in milliseconds, or `nil`."
  @spec milliseconds(nil | Google.Protobuf.Duration.t()) :: nil | integer()
  def milliseconds(nil), do: nil
  def milliseconds(duration), do: Duration.to_milliseconds(duration)

  @doc "A `WorkflowExecution` as a plain map, or `nil` when the field is unset."
  @spec execution(nil | Temporal.Api.Common.V1.WorkflowExecution.t()) :: nil | map()
  def execution(nil), do: nil

  def execution(%{workflow_id: workflow_id, run_id: run_id}),
    do: %{workflow_id: workflow_id, run_id: run_id}

  @doc "Decodes a `Memo`, running the connection's codec chain."
  @spec memo(nil | Temporal.Api.Common.V1.Memo.t(), Connection.t()) :: map()
  def memo(memo, connection), do: Payloads.decode_memo(memo, connection)

  @doc "Decodes a `SearchAttributes` proto into typed values."
  @spec search_attributes(nil | Temporal.Api.Common.V1.SearchAttributes.t()) :: map()
  def search_attributes(attributes), do: SearchAttributes.from_proto(attributes)

  @doc "Decodes a `Header`, which deliberately bypasses the codec chain."
  @spec header(nil | Temporal.Api.Common.V1.Header.t(), Connection.t()) :: map()
  def header(header, connection), do: Payloads.decode_header(header, connection)

  @doc "Decodes a `Payloads` message, unwrapping a single value."
  @spec payloads(nil | Temporal.Api.Common.V1.Payloads.t(), Connection.t()) :: term()
  def payloads(nil, _connection), do: nil

  def payloads(payloads, connection) do
    case Connection.decode(connection, payloads) do
      [] -> nil
      [value] -> value
      values -> values
    end
  end

  @doc "Decodes a single `Payload`."
  @spec payload(nil | Temporal.Api.Common.V1.Payload.t(), Connection.t()) :: term()
  def payload(nil, _connection), do: nil
  def payload(payload, connection), do: Connection.decode_one(connection, payload)

  @doc "Converts a `Failure` to its Elixir exception, or `nil`."
  @spec failure(nil | Temporal.Api.Failure.V1.Failure.t(), Connection.t()) :: nil | Exception.t()
  def failure(nil, _connection), do: nil
  def failure(failure, connection), do: FailureConverter.from_failure(failure, connection)

  @doc """
  Decodes a count response, resolving each aggregation group's search-attribute payloads.

  Group values are search attributes, so they are read with the JSON converter and never the
  connection's — see `Temporal.Common.SearchAttributes`.
  """
  @spec count(struct() | map()) :: map()
  def count(response) do
    groups =
      response
      |> Map.get(:groups)
      |> List.wrap()
      |> Enum.map(fn group ->
        %{
          count: group.count,
          group_values:
            Enum.map(
              List.wrap(group.group_values),
              &Temporal.Common.DataConverter.decode_one!(
                Temporal.Common.DataConverter.JSON,
                &1
              )
            )
        }
      end)

    %{count: Map.get(response, :count) || 0, groups: groups, raw: response}
  end
end

defmodule Temporal.Client.Description.WorkflowExecution do
  @moduledoc """
  One Workflow Execution, as `describe/2` and `list/3` report it.

  `raw` is the whole `DescribeWorkflowExecutionResponse` for a describe and the
  `WorkflowExecutionInfo` entry for a list, so pending Activities, pending children, and callbacks
  stay reachable without this struct having to model them.
  """

  alias Temporal.Client.Description, as: D

  defstruct [
    :workflow_id,
    :run_id,
    :workflow_type,
    :task_queue,
    :status,
    :history_length,
    :history_size_bytes,
    :state_transition_count,
    :start_time,
    :execution_time,
    :close_time,
    :execution_duration,
    :parent_execution,
    :root_execution,
    :first_run_id,
    :priority,
    :raw,
    memo: %{},
    search_attributes: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "Builds the read model from a `WorkflowExecutionInfo`, decoding memo and search attributes."
  @spec from_proto(nil | struct(), Temporal.Client.Connection.t(), term()) :: nil | t()
  def from_proto(info, connection, raw \\ nil)

  def from_proto(nil, _connection, _raw), do: nil

  def from_proto(info, connection, raw) do
    %__MODULE__{
      workflow_id: info.execution && info.execution.workflow_id,
      run_id: info.execution && info.execution.run_id,
      workflow_type: info.type && info.type.name,
      task_queue: info.task_queue,
      status: info.status,
      history_length: info.history_length,
      history_size_bytes: info.history_size_bytes,
      state_transition_count: info.state_transition_count,
      start_time: D.datetime(info.start_time),
      execution_time: D.datetime(info.execution_time),
      close_time: D.datetime(info.close_time),
      execution_duration: D.milliseconds(info.execution_duration),
      parent_execution: D.execution(info.parent_execution),
      root_execution: D.execution(info.root_execution),
      first_run_id: info.first_run_id,
      priority: info.priority,
      memo: D.memo(info.memo, connection),
      search_attributes: D.search_attributes(info.search_attributes),
      raw: raw || info
    }
  end
end

defmodule Temporal.Client.Description.Schedule do
  @moduledoc """
  One Schedule, as `Temporal.Client.ScheduleHandle.describe/2` reports it.

  `schedule` is the plain-data shape `Temporal.Client.Schedule.Spec.to_proto/3` accepts, which is
  what makes the read-modify-write round trip its moduledoc promises actually reachable from
  `describe/2` — before this, only `update/3` ever applied `Spec.from_proto/1`.
  """

  alias Temporal.Client.Description, as: D
  alias Temporal.Client.Schedule.Spec

  defstruct [
    :schedule_id,
    :schedule,
    :info,
    :conflict_token,
    :raw,
    memo: %{},
    search_attributes: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "Builds the read model from a `DescribeScheduleResponse`."
  @spec from_proto(struct(), String.t(), Temporal.Client.Connection.t()) :: t()
  def from_proto(response, schedule_id, connection) do
    %__MODULE__{
      schedule_id: schedule_id,
      schedule: Spec.from_proto(Map.get(response, :schedule)),
      info: Map.get(response, :info),
      conflict_token: Map.get(response, :conflict_token),
      memo: D.memo(Map.get(response, :memo), connection),
      search_attributes: D.search_attributes(Map.get(response, :search_attributes)),
      raw: response
    }
  end
end

defmodule Temporal.Client.Description.ScheduleEntry do
  @moduledoc "One Schedule as `Temporal.Client.Schedule.list/2` summarises it."

  alias Temporal.Client.Description, as: D
  alias Temporal.Client.Schedule.Spec

  defstruct [
    :schedule_id,
    :spec,
    :workflow_type,
    :note,
    :paused,
    :recent_actions,
    :next_action_times,
    :raw,
    memo: %{},
    search_attributes: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "Builds the summary from a `ScheduleListEntry`."
  @spec from_proto(struct(), Temporal.Client.Connection.t()) :: t()
  def from_proto(entry, connection) do
    info = entry.info

    %__MODULE__{
      schedule_id: entry.schedule_id,
      spec: info && Spec.spec_from_proto(info.spec),
      workflow_type: info && info.workflow_type && info.workflow_type.name,
      note: info && info.notes,
      paused: info && info.paused,
      recent_actions: (info && info.recent_actions) || [],
      next_action_times: Enum.map((info && info.future_action_times) || [], &D.datetime/1),
      memo: D.memo(entry.memo, connection),
      search_attributes: D.search_attributes(entry.search_attributes),
      raw: entry
    }
  end
end

defmodule Temporal.Client.Description.ActivityExecution do
  @moduledoc """
  One standalone Activity Execution, as `describe/2` and `list/3` report it.

  `ActivityExecutionInfo` carries no memo — the server does not model one for Activities — so only
  search attributes, the header, and the payload-bearing fields are decoded here.
  """

  alias Temporal.Client.Description, as: D

  defstruct [
    :activity_id,
    :run_id,
    :activity_type,
    :status,
    :run_state,
    :task_queue,
    :attempt,
    :schedule_time,
    :close_time,
    :last_heartbeat_time,
    :execution_duration,
    :state_transition_count,
    :heartbeat_details,
    :last_failure,
    :input,
    :priority,
    :raw,
    header: %{},
    search_attributes: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "Builds the read model from an `ActivityExecutionInfo` or an `ActivityExecutionListInfo`."
  @spec from_proto(nil | struct(), Temporal.Client.Connection.t(), keyword()) :: nil | t()
  def from_proto(info, connection, options \\ [])

  def from_proto(nil, _connection, _options), do: nil

  def from_proto(info, connection, options) do
    %__MODULE__{
      activity_id: info.activity_id,
      run_id: info.run_id,
      activity_type: info.activity_type && info.activity_type.name,
      status: info.status,
      run_state: Map.get(info, :run_state),
      task_queue: info.task_queue,
      attempt: Map.get(info, :attempt),
      schedule_time: D.datetime(info.schedule_time),
      close_time: D.datetime(info.close_time),
      last_heartbeat_time: D.datetime(Map.get(info, :last_heartbeat_time)),
      execution_duration: D.milliseconds(Map.get(info, :execution_duration)),
      state_transition_count: Map.get(info, :state_transition_count),
      heartbeat_details: D.payloads(Map.get(info, :heartbeat_details), connection),
      last_failure: D.failure(Map.get(info, :last_failure), connection),
      input: D.payloads(Keyword.get(options, :input), connection),
      priority: Map.get(info, :priority),
      header: D.header(Map.get(info, :header), connection),
      search_attributes: D.search_attributes(info.search_attributes),
      raw: Keyword.get(options, :raw, info)
    }
  end
end

defmodule Temporal.Client.Description.NexusOperation do
  @moduledoc "One Nexus Operation Execution, as `describe/2` and `list/3` report it."

  alias Temporal.Client.Description, as: D

  defstruct [
    :operation_id,
    :run_id,
    :endpoint,
    :service,
    :operation,
    :status,
    :state,
    :attempt,
    :schedule_time,
    :close_time,
    :execution_duration,
    :state_transition_count,
    :operation_token,
    :last_attempt_failure,
    :input,
    :raw,
    search_attributes: %{}
  ]

  @type t :: %__MODULE__{}

  @doc "Builds the read model from a `NexusOperationExecutionInfo` or its list counterpart."
  @spec from_proto(nil | struct(), Temporal.Client.Connection.t(), keyword()) :: nil | t()
  def from_proto(info, connection, options \\ [])

  def from_proto(nil, _connection, _options), do: nil

  def from_proto(info, connection, options) do
    %__MODULE__{
      operation_id: info.operation_id,
      run_id: info.run_id,
      endpoint: info.endpoint,
      service: info.service,
      operation: info.operation,
      status: info.status,
      state: Map.get(info, :state),
      attempt: Map.get(info, :attempt),
      schedule_time: D.datetime(info.schedule_time),
      close_time: D.datetime(info.close_time),
      execution_duration: D.milliseconds(Map.get(info, :execution_duration)),
      state_transition_count: Map.get(info, :state_transition_count),
      operation_token: Map.get(info, :operation_token),
      last_attempt_failure: D.failure(Map.get(info, :last_attempt_failure), connection),
      input: D.payload(Keyword.get(options, :input), connection),
      search_attributes: D.search_attributes(info.search_attributes),
      raw: Keyword.get(options, :raw, info)
    }
  end
end
