defmodule Temporal.Worker.WorkflowHistory do
  @moduledoc false

  alias Temporal.Worker.WorkflowCache.Entry
  alias Temporal.Workflow.Codec
  alias Temporal.Workflow.History.Index

  def index(_cached, task, [%{event_id: 1} | _] = events, %Codec{} = codec) do
    if contiguous_from?(events, 1) and complete?(task, events),
      do: {:ok, Index.build(events, codec)},
      else: :rebuild
  end

  def index(%Entry{} = cached, task, [], _codec) do
    if query_task?(task), do: {:ok, cached.index}, else: :rebuild
  end

  def index(%Entry{} = cached, task, events, %Codec{} = codec) do
    expected_first_id = cached.previous_started_event_id + 1

    if task.previous_started_event_id == cached.previous_started_event_id and
         contiguous_from?(events, expected_first_id) and complete?(task, events) do
      {:ok, Index.append(cached.index, events, codec)}
    else
      :rebuild
    end
  end

  def index(_cached, _task, _events, _codec), do: :rebuild

  def validate_full(task, [%{event_id: 1} | _] = events) do
    if contiguous_from?(events, 1) and complete?(task, events),
      do: :ok,
      else: {:error, :invalid_or_incomplete_workflow_history}
  end

  def validate_full(_task, _events),
    do: {:error, :invalid_or_incomplete_workflow_history}

  defp complete?(%{query: query}, _events) when not is_nil(query), do: true
  defp complete?(task, events), do: List.last(events).event_id == task.started_event_id

  defp contiguous_from?(events, first_id) do
    events
    |> Enum.reduce_while(first_id, fn event, expected ->
      if event.event_id == expected,
        do: {:cont, expected + 1},
        else: {:halt, :invalid}
    end)
    |> Kernel.!==(:invalid)
  end

  defp query_task?(task), do: not is_nil(task.query) or map_size(task.queries || %{}) > 0
end
