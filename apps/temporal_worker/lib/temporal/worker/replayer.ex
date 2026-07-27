defmodule Temporal.Worker.Replayer do
  @moduledoc "Offline Workflow Event History replay and nondeterminism detection."

  alias Temporal.Workflow.{Codec, Runtime}
  alias Temporal.Api.Common.V1.WorkflowExecution
  alias Temporal.Api.History.V1.History
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse

  # The server resolves omitted timeouts and can enforce a larger backoff. Compare timeouts only
  # when the command sets them, and do not compare backoff against the server's effective value.
  @continue_as_new_optional_fields [
    :workflow_run_timeout,
    :workflow_task_timeout,
    :header,
    :memo,
    :search_attributes,
    :inherit_build_id,
    :initial_versioning_behavior
  ]

  @spec replay(module(), History.t() | [struct()], keyword()) :: :ok | {:error, term()}
  def replay(workflow, history, options \\ []) do
    events = if match?(%History{}, history), do: history.events, else: history

    with {:ok, task} <- synthetic_task(events, options),
         {:ok, result} <- Runtime.run(workflow, task, events, runtime_options(task, options)),
         :ok <- verify_terminal(events, result, options) do
      :ok
    else
      {:error, reason, stacktrace} -> {:error, {reason, stacktrace}}
      error -> error
    end
  end

  @spec replay_json(module(), binary(), keyword()) :: :ok | {:error, term()}
  def replay_json(workflow, json, options \\ []) do
    with {:ok, history} <- Protobuf.JSON.decode(json, History) do
      replay(workflow, history, options)
    end
  end

  @spec replay_file(module(), Path.t(), keyword()) :: :ok | {:error, term()}
  def replay_file(workflow, path, options \\ []) do
    with {:ok, json} <- File.read(path) do
      replay_json(workflow, json, options)
    end
  end

  @typedoc """
  One history to replay.

  The source is a decoded `History`, a bare list of events, `{:json, binary}`, or
  `{:file, path}`. The optional third element is per-history options merged over the batch's.
  """
  @type history_item ::
          {module(), History.t() | [struct()] | {:json, binary()} | {:file, Path.t()}}
          | {module(), History.t() | [struct()] | {:json, binary()} | {:file, Path.t()},
             keyword()}

  @typedoc "The outcome of replaying one history. `:error` is `nil` when the replay succeeded."
  @type replay_result :: %{
          workflow: module(),
          workflow_id: String.t() | nil,
          run_id: String.t() | nil,
          error: nil | term()
        }

  @doc """
  Replays many histories, returning one result per history.

  A regression suite replays every history it has archived, and the useful output is *which* ones
  broke — not the first one. `replay/3` answers for a single history and stops at the first
  problem; this keeps going and reports each outcome, including histories that fail to parse and
  Workflows that raise.

      histories
      |> Replayer.replay_histories()
      |> Enum.reject(&(&1.error == nil))

  Options apply to every history; a three-element item carries its own, merged on top:

      Replayer.replay_histories([
        {OrderWorkflow, {:file, "fixtures/order.json"}},
        {OrderWorkflow, events, [namespace: "other"]}
      ])

  Use `stream_histories/2` when the batch is large enough that holding every result is wasteful,
  and `replay_histories!/2` when any failure should abort a test.
  """
  @spec replay_histories(Enumerable.t(), keyword()) :: [replay_result()]
  def replay_histories(histories, options \\ []),
    do: histories |> stream_histories(options) |> Enum.to_list()

  @doc """
  The lazy form of `replay_histories/2`.

  Each history is read and replayed only as its result is demanded, so a directory of thousands of
  archived histories can be replayed without loading them all first.
  """
  @spec stream_histories(Enumerable.t(), keyword()) :: Enumerable.t()
  def stream_histories(histories, options \\ []),
    do: Stream.map(histories, &replay_item(&1, options))

  @doc """
  Replays many histories and raises unless every one succeeds.

  The message names every failing history rather than only the first, which is what makes a single
  test run enough to see the whole blast radius of a Workflow change.
  """
  @spec replay_histories!(Enumerable.t(), keyword()) :: [replay_result()]
  def replay_histories!(histories, options \\ []) do
    results = replay_histories(histories, options)

    case Enum.filter(results, &(&1.error != nil)) do
      [] ->
        results

      failures ->
        detail =
          Enum.map_join(failures, "\n", fn failure ->
            "  #{inspect(failure.workflow)} #{failure.workflow_id || "?"}: " <>
              inspect(failure.error)
          end)

        raise "#{length(failures)} of #{length(results)} histories failed to replay:\n" <> detail
    end
  end

  defp replay_item({workflow, source}, options), do: replay_item({workflow, source, []}, options)

  defp replay_item({workflow, source, item_options}, options) do
    options = Keyword.merge(options, item_options)

    case load_events(source) do
      {:ok, events} -> replay_events(workflow, events, options)
      {:error, reason} -> result(workflow, nil, nil, reason)
    end
  end

  defp replay_events(workflow, events, options) do
    {workflow_id, run_id} = identify(events, options)

    try do
      case replay(workflow, events, options) do
        :ok -> result(workflow, workflow_id, run_id, nil)
        {:error, reason} -> result(workflow, workflow_id, run_id, reason)
      end
    catch
      kind, reason -> result(workflow, workflow_id, run_id, {kind, reason, __STACKTRACE__})
    end
  end

  defp result(workflow, workflow_id, run_id, error),
    do: %{workflow: workflow, workflow_id: workflow_id, run_id: run_id, error: error}

  defp load_events({:file, path}) do
    with {:ok, json} <- File.read(path), do: load_events({:json, json})
  end

  defp load_events({:json, json}) do
    with {:ok, history} <- Protobuf.JSON.decode(json, History), do: {:ok, history.events}
  end

  defp load_events(%History{events: events}), do: {:ok, events}
  defp load_events(events) when is_list(events), do: {:ok, events}
  defp load_events(other), do: {:error, {:invalid_history_source, other}}

  defp identify(events, options) do
    case synthetic_task(events, options) do
      {:ok, task} -> {task.workflow_execution.workflow_id, task.workflow_execution.run_id}
      {:error, _reason} -> {nil, nil}
    end
  end

  @doc false
  @spec synthetic_task([map()], keyword()) ::
          {:ok, PollWorkflowTaskQueueResponse.t()} | {:error, :invalid_history}
  def synthetic_task(events, options) do
    start =
      Enum.find_value(events, fn
        %{attributes: {:workflow_execution_started_event_attributes, attrs}} -> attrs
        _ -> nil
      end)

    {previous_started, latest_started} =
      Enum.reduce(events, {nil, nil}, fn
        %{attributes: {:workflow_task_started_event_attributes, _}} = event,
        {_previous, latest} ->
          {latest, event}

        _event, started ->
          started
      end)

    if start && latest_started do
      {:ok,
       %PollWorkflowTaskQueueResponse{
         task_token: <<>>,
         workflow_execution: %WorkflowExecution{
           workflow_id:
             Keyword.get(options, :workflow_id, start.workflow_id || "replay-workflow"),
           run_id: Keyword.get(options, :run_id, start.original_execution_run_id || "replay-run")
         },
         workflow_type: start.workflow_type,
         workflow_execution_task_queue: start.task_queue,
         previous_started_event_id: started_event_id(previous_started),
         started_event_id: latest_started.event_id,
         started_time: latest_started.event_time,
         history: %History{events: events},
         query: Keyword.get(options, :query),
         queries: Keyword.get(options, :queries, %{}),
         messages: Keyword.get(options, :messages, [])
       }}
    else
      {:error, :invalid_history}
    end
  end

  defp runtime_options(task, options) do
    [
      namespace: Keyword.get(options, :namespace, "default"),
      task_queue: task.workflow_execution_task_queue.name,
      data_converter:
        options
        |> Keyword.get(:data_converter, Temporal.Common.DataConverter.default())
        |> Temporal.Common.DataConverter.resolve(),
      payload_codecs: Keyword.get(options, :payload_codecs, []),
      encode_common_attributes: Keyword.get(options, :encode_common_attributes, false),
      query_only: Keyword.get(options, :query_only, false),
      interceptors: Keyword.get(options, :interceptors, []),
      replay_only: true
    ]
  end

  defp started_event_id(nil), do: 0
  defp started_event_id(event), do: event.event_id

  defp verify_terminal(events, result, options) do
    terminal = events |> Enum.reverse() |> Enum.find_value(&terminal_event/1)

    case {terminal, List.last(result.commands)} do
      {nil, _command} ->
        :ok

      {{expected_type, expected_field, expected_attrs},
       %{command_type: actual_type, attributes: {actual_field, actual_attrs}}}
      when expected_type == actual_type and expected_field == actual_field ->
        verify_terminal_attributes(
          expected_type,
          expected_attrs,
          actual_attrs,
          Codec.from_options(options)
        )

      {{expected_type, _expected_field, _expected_attrs}, command} ->
        {:error, {:terminal_command_mismatch, expected_type, command}}
    end
  end

  defp terminal_event(event) do
    case event.attributes do
      {:workflow_execution_completed_event_attributes, attrs} ->
        {
          :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
          :complete_workflow_execution_command_attributes,
          attrs
        }

      {:workflow_execution_failed_event_attributes, attrs} ->
        {
          :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
          :fail_workflow_execution_command_attributes,
          attrs
        }

      {:workflow_execution_canceled_event_attributes, attrs} ->
        {
          :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
          :cancel_workflow_execution_command_attributes,
          attrs
        }

      {:workflow_execution_continued_as_new_event_attributes, attrs} ->
        {
          :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
          :continue_as_new_workflow_execution_command_attributes,
          attrs
        }

      _other ->
        nil
    end
  end

  defp verify_terminal_attributes(
         :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION = type,
         expected,
         actual,
         codec
       ) do
    compare_terminal_attributes(type, [
      {:result, workflow_result(codec, Map.get(expected, :result)),
       workflow_result(codec, Map.get(actual, :result))}
    ])
  end

  defp verify_terminal_attributes(
         :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION = type,
         expected,
         actual,
         _codec
       ) do
    {expected_failure, actual_failure} =
      comparable_failures(Map.get(expected, :failure), Map.get(actual, :failure))

    compare_terminal_attributes(type, [{:failure, expected_failure, actual_failure}])
  end

  defp verify_terminal_attributes(
         :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION = type,
         expected,
         actual,
         codec
       ) do
    compare_terminal_attributes(type, [
      {:details, decode_payloads(codec, Map.get(expected, :details)),
       decode_payloads(codec, Map.get(actual, :details))}
    ])
  end

  defp verify_terminal_attributes(
         :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION = type,
         expected,
         actual,
         codec
       ) do
    comparisons =
      [
        {:workflow_type, name(Map.get(expected, :workflow_type)),
         name(Map.get(actual, :workflow_type))},
        {:task_queue, name(Map.get(expected, :task_queue)), name(Map.get(actual, :task_queue))},
        {:input, decode_payloads(codec, Map.get(expected, :input)),
         decode_payloads(codec, Map.get(actual, :input))}
      ] ++ continue_as_new_optional_comparisons(expected, actual)

    compare_terminal_attributes(type, comparisons)
  end

  defp compare_terminal_attributes(type, comparisons) do
    case Enum.find(comparisons, fn {_field, expected, actual} -> expected !== actual end) do
      nil ->
        :ok

      {field, expected, actual} ->
        {:error, {:terminal_command_attribute_mismatch, type, field, expected, actual}}
    end
  end

  defp workflow_result(codec, payloads) do
    case decode_payloads(codec, payloads) do
      # The parent Erlang SDK encodes no result as zero payloads. In the Elixir API its equivalent
      # is an empty-list return, encoded as one payload.
      [[]] -> []
      values -> values
    end
  end

  defp decode_payloads(_codec, nil), do: []
  defp decode_payloads(codec, payloads), do: Codec.decode(codec, payloads)

  defp comparable_failures(nil, nil), do: {nil, nil}
  defp comparable_failures(nil, actual), do: {nil, comparable_failure(actual)}
  defp comparable_failures(expected, nil), do: {comparable_failure(expected), nil}

  defp comparable_failures(expected, actual) do
    {expected_cause, actual_cause} =
      comparable_failures(Map.get(expected, :cause), Map.get(actual, :cause))

    expected_info = Map.get(expected, :failure_info)
    expected_encoded = Map.get(expected, :encoded_attributes)

    actual_info = if is_nil(expected_info), do: nil, else: Map.get(actual, :failure_info)

    actual_encoded =
      if is_nil(expected_encoded), do: nil, else: Map.get(actual, :encoded_attributes)

    {
      %{
        message: Map.get(expected, :message),
        encoded_attributes: expected_encoded,
        cause: expected_cause,
        failure_info: expected_info
      },
      %{
        message: Map.get(actual, :message),
        encoded_attributes: actual_encoded,
        cause: actual_cause,
        failure_info: actual_info
      }
    }
  end

  defp comparable_failure(nil), do: nil

  defp comparable_failure(failure) do
    %{
      message: Map.get(failure, :message),
      encoded_attributes: Map.get(failure, :encoded_attributes),
      cause: comparable_failure(Map.get(failure, :cause)),
      failure_info: Map.get(failure, :failure_info)
    }
  end

  defp continue_as_new_optional_comparisons(expected, actual) do
    Enum.flat_map(@continue_as_new_optional_fields, fn field ->
      actual_value = Map.get(actual, field)

      if compare_continue_as_new_value?(field, actual_value) do
        [{field, Map.get(expected, field), actual_value}]
      else
        []
      end
    end)
  end

  defp compare_continue_as_new_value?(_field, nil), do: false
  defp compare_continue_as_new_value?(:inherit_build_id, false), do: false

  defp compare_continue_as_new_value?(
         :initial_versioning_behavior,
         :CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED
       ),
       do: false

  defp compare_continue_as_new_value?(_field, _value), do: true

  defp name(nil), do: nil
  defp name(value), do: Map.get(value, :name)
end
