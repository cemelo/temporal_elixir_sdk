defmodule Temporal.Worker.WorkflowCache do
  @moduledoc false
  use GenServer

  alias Temporal.Common.Telemetry

  defmodule Entry do
    @moduledoc false
    defstruct [:index, :previous_started_event_id]
  end

  def start_link(options) do
    GenServer.start_link(__MODULE__, options, name: Keyword.get(options, :name))
  end

  def take(cache, run_id), do: GenServer.call(cache, {:take, run_id})
  def put(cache, run_id, %Entry{} = entry), do: GenServer.call(cache, {:put, run_id, entry})
  def delete(cache, run_id), do: GenServer.call(cache, {:delete, run_id})
  def status(cache), do: GenServer.call(cache, :status)

  @impl true
  def init(options) do
    max_size = Keyword.fetch!(options, :max_size)

    if not is_integer(max_size) or max_size <= 0 do
      raise ArgumentError, "workflow cache max_size must be a positive integer"
    end

    {:ok,
     %{
       max_size: max_size,
       entries: %{},
       recency: :gb_trees.empty(),
       generation: 0,
       hits: 0,
       misses: 0,
       evictions: 0,
       tags: %{
         namespace: Keyword.get(options, :namespace),
         task_queue: Keyword.get(options, :task_queue)
       }
     }}
  end

  @impl true
  def handle_call({:take, run_id}, _from, state) do
    case Map.pop(state.entries, run_id) do
      {nil, _entries} ->
        report(state, :miss)
        {:reply, :miss, %{state | misses: state.misses + 1}}

      {{entry, generation}, entries} ->
        report(state, :hit)

        state = %{
          state
          | entries: entries,
            recency: :gb_trees.delete_any(generation, state.recency),
            hits: state.hits + 1
        }

        {:reply, {:ok, entry}, state}
    end
  end

  def handle_call({:put, run_id, entry}, _from, state) do
    state = remove(state, run_id)
    generation = state.generation + 1

    state = %{
      state
      | entries: Map.put(state.entries, run_id, {entry, generation}),
        recency: :gb_trees.enter(generation, run_id, state.recency),
        generation: generation
    }

    {:reply, :ok, evict(state)}
  end

  def handle_call({:delete, run_id}, _from, state) do
    {:reply, :ok, remove(state, run_id)}
  end

  def handle_call(:status, _from, state) do
    status =
      Map.take(state, [:max_size, :hits, :misses, :evictions])
      |> Map.put(:size, map_size(state.entries))

    {:reply, status, state}
  end

  defp remove(state, run_id) do
    case Map.pop(state.entries, run_id) do
      {nil, _entries} ->
        state

      {{_entry, generation}, entries} ->
        %{
          state
          | entries: entries,
            recency: :gb_trees.delete_any(generation, state.recency)
        }
    end
  end

  defp evict(state) when map_size(state.entries) <= state.max_size, do: state

  defp evict(state) do
    {_generation, run_id, recency} = :gb_trees.take_smallest(state.recency)
    report(state, :forced_eviction)

    state = %{
      state
      | entries: Map.delete(state.entries, run_id),
        recency: recency,
        evictions: state.evictions + 1
    }

    evict(state)
  end

  defp report(state, outcome) do
    Telemetry.execute([:worker, :cache], %{count: 1}, Map.put(state.tags, :outcome, outcome))
  end
end
