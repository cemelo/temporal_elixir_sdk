defmodule Temporal.Worker.WorkflowCacheTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.WorkflowCache
  alias Temporal.Worker.WorkflowCache.Entry

  test "rejects invalid capacity before accepting cache entries" do
    for max_size <- [0, -1, 1.5, :invalid] do
      assert_raise ArgumentError, ~r/must be a positive integer/, fn ->
        WorkflowCache.init(max_size: max_size)
      end
    end
  end

  test "deletes entries and tolerates deleting missing executions" do
    cache = start_supervised!({WorkflowCache, max_size: 2})
    assert :ok = WorkflowCache.put(cache, "run", entry(1))
    assert :ok = WorkflowCache.delete(cache, "run")
    assert :ok = WorkflowCache.delete(cache, "missing")
    assert :miss = WorkflowCache.take(cache, "run")
    assert %{size: 0} = WorkflowCache.status(cache)
  end

  test "keeps a bounded least-recently-used cache" do
    cache = start_supervised!({WorkflowCache, max_size: 2})

    assert :ok = WorkflowCache.put(cache, "run-1", entry(1))
    assert :ok = WorkflowCache.put(cache, "run-2", entry(2))

    assert {:ok, %Entry{previous_started_event_id: 1} = run_1} =
             WorkflowCache.take(cache, "run-1")

    assert :ok = WorkflowCache.put(cache, "run-1", run_1)
    assert :ok = WorkflowCache.put(cache, "run-3", entry(3))

    assert :miss = WorkflowCache.take(cache, "run-2")
    assert {:ok, %Entry{previous_started_event_id: 1}} = WorkflowCache.take(cache, "run-1")
    assert {:ok, %Entry{previous_started_event_id: 3}} = WorkflowCache.take(cache, "run-3")

    assert %{evictions: 1, hits: 3, max_size: 2, misses: 1, size: 0} =
             WorkflowCache.status(cache)
  end

  test "recency bookkeeping stays bounded across repeated Workflow Tasks" do
    cache = start_supervised!({WorkflowCache, max_size: 10})
    cached = entry(7)
    assert :ok = WorkflowCache.put(cache, "run", cached)

    for _ <- 1..100 do
      assert {:ok, ^cached} = WorkflowCache.take(cache, "run")
      assert :ok = WorkflowCache.put(cache, "run", cached)
    end

    state = :sys.get_state(cache)
    assert map_size(state.entries) == 1
    assert :gb_trees.size(state.recency) == 1
  end

  test "high-cardinality churn keeps entries and recency bounded" do
    cache = start_supervised!({WorkflowCache, max_size: 17})

    for generation <- 1..5_000 do
      run_id = "run-#{rem(generation, 101)}"
      assert :ok = WorkflowCache.put(cache, run_id, entry(generation))

      if rem(generation, 7) == 0 do
        case WorkflowCache.take(cache, run_id) do
          {:ok, cached} -> assert :ok = WorkflowCache.put(cache, run_id, cached)
          :miss -> :ok
        end
      end
    end

    state = :sys.get_state(cache)
    assert map_size(state.entries) == 17
    assert :gb_trees.size(state.recency) == 17
    assert %{size: 17, max_size: 17, evictions: evictions} = WorkflowCache.status(cache)
    assert evictions > 4_000
  end

  test "take reserves an entry until the caller commits it again" do
    cache = start_supervised!({WorkflowCache, max_size: 1})
    cached = entry(7)

    assert :ok = WorkflowCache.put(cache, "run", cached)
    assert {:ok, ^cached} = WorkflowCache.take(cache, "run")
    assert :miss = WorkflowCache.take(cache, "run")
    assert :ok = WorkflowCache.put(cache, "run", cached)
    assert %{size: 1} = WorkflowCache.status(cache)
  end

  defp entry(started_event_id) do
    %Entry{
      index: %Temporal.Workflow.History.Index{},
      previous_started_event_id: started_event_id
    }
  end
end
