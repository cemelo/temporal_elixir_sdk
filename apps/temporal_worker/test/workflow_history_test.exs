defmodule Temporal.Worker.WorkflowHistoryTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Query.V1.WorkflowQuery
  alias Temporal.Worker.{WorkflowCache, WorkflowHistory}
  alias Temporal.Workflow.{Codec, History.Index}

  @codec Codec.from_options([])

  test "builds a complete full history and rejects truncation or gaps" do
    task = task(started_event_id: 3)

    assert {:ok, %Index{history_length: 3}} =
             WorkflowHistory.index(nil, task, events(1..3), @codec)

    assert :rebuild = WorkflowHistory.index(nil, task, events(1..2), @codec)
    assert :rebuild = WorkflowHistory.index(nil, task, [event(1), event(3)], @codec)

    assert :ok = WorkflowHistory.validate_full(task, events(1..3))

    assert {:error, :invalid_or_incomplete_workflow_history} =
             WorkflowHistory.validate_full(task, events(1..2))
  end

  test "appends only a contiguous sticky history at the cached Workflow Task boundary" do
    cached = %WorkflowCache.Entry{
      index: %Index{history_length: 3},
      previous_started_event_id: 3
    }

    task = task(previous_started_event_id: 3, started_event_id: 6)

    assert {:ok, %Index{history_length: 6}} =
             WorkflowHistory.index(cached, task, events(4..6), @codec)

    assert :rebuild = WorkflowHistory.index(cached, task, events(5..6), @codec)

    assert :rebuild =
             WorkflowHistory.index(
               cached,
               task(previous_started_event_id: 2, started_event_id: 6),
               events(4..6),
               @codec
             )
  end

  test "uses an empty cached history only for Query tasks" do
    cached = %WorkflowCache.Entry{
      index: %Index{history_length: 7},
      previous_started_event_id: 7
    }

    assert {:ok, %Index{history_length: 7}} =
             WorkflowHistory.index(cached, task(query: %WorkflowQuery{}), [], @codec)

    assert {:ok, %Index{history_length: 7}} =
             WorkflowHistory.index(
               cached,
               task(queries: %{"query-id" => %WorkflowQuery{}}),
               [],
               @codec
             )

    assert :rebuild = WorkflowHistory.index(cached, task(), [], @codec)
  end

  test "full histories must begin at Event ID one and remain contiguous" do
    task = task(started_event_id: 3)

    assert :rebuild = WorkflowHistory.index(nil, task, [], @codec)
    assert :rebuild = WorkflowHistory.index(nil, task, events(2..3), @codec)

    assert {:error, :invalid_or_incomplete_workflow_history} =
             WorkflowHistory.validate_full(task, [])

    assert {:error, :invalid_or_incomplete_workflow_history} =
             WorkflowHistory.validate_full(task, events(2..3))

    cached = %WorkflowCache.Entry{
      index: %Index{history_length: 99},
      previous_started_event_id: 99
    }

    assert {:ok, %Index{history_length: 3}} =
             WorkflowHistory.index(cached, task, events(1..3), @codec)
  end

  test "legacy Queries may replay closed histories beyond a Workflow Task boundary" do
    query_task = task(query: %WorkflowQuery{}, started_event_id: 0)
    assert :ok = WorkflowHistory.validate_full(query_task, events(1..5))
  end

  defp task(overrides \\ []) do
    Map.merge(
      %{
        previous_started_event_id: 0,
        started_event_id: 3,
        query: nil,
        queries: %{}
      },
      Map.new(overrides)
    )
  end

  defp events(range), do: Enum.map(range, &event/1)
  defp event(id), do: %{event_id: id, attributes: nil}
end
