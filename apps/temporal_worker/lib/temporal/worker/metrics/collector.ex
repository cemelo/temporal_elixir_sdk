defmodule Temporal.Worker.Metrics.Collector do
  @moduledoc """
  Samples the Worker's gauges on an interval and emits them as `:telemetry` events.

  `temporal_worker_task_slots_available`, `temporal_worker_task_slots_used`,
  `temporal_num_pollers` and `temporal_sticky_cache_size` are *levels*, not events. The obvious
  implementation — emit from `Temporal.Worker.SlotSupplier` whenever a slot moves — is wrong here:
  that GenServer holds every poller for its task type, and `:telemetry.execute/3` runs attached
  handlers synchronously in the calling process, so a single slow reporter would convert a
  dashboard problem into a Worker throughput problem. This process reads the existing `status/1`
  functions instead, so the cost of a slow handler is borne by a process nothing waits on.

  Started last under `Temporal.Worker.Supervisor`, so everything it samples already exists.

  ## Options

    * `:metrics` — `false` disables sampling entirely (default `true`)
    * `:metrics_interval_ms` — sampling period (default `10_000`)

  ## Shutdown

  `terminate/2` emits one final zero sample. Without it a Prometheus-style reporter keeps serving
  the last value it saw forever, so a Worker that was scaled down an hour ago still shows as holding
  slots — the failure mode where a dashboard is worse than no dashboard.

  It zeroes only the series this collector actually published, which is why the published set is
  remembered as it samples. Zeroing everything unconditionally *created* series: a Worker with no
  Nexus has no Nexus slot supplier and never reports one, and would then emit
  `worker_task_slots_available{worker_type="NexusWorker"}` exactly once, at shutdown — a
  time series whose entire existence is the Worker's death.
  """

  use GenServer

  alias Temporal.Worker.{Metrics, Poller, SlotSupplier, WorkflowCache}

  @default_interval_ms 10_000

  @slot_types [:workflow, :activity, :local_activity, :nexus]

  @poller_types [{:workflow, false}, {:workflow, true}, {:activity, false}, {:nexus, false}]

  def start_link(options), do: GenServer.start_link(__MODULE__, options)

  @doc "Whether a Worker configured this way wants a collector at all."
  @spec enabled?(keyword()) :: boolean()
  def enabled?(options), do: Keyword.get(options, :metrics, true) != false

  @impl true
  def init(options) do
    Process.flag(:trap_exit, true)

    state = %{
      id: Keyword.fetch!(options, :id),
      supervisor: Keyword.get(options, :supervisor),
      namespace: Keyword.get(options, :namespace),
      task_queue: Keyword.get(options, :task_queue),
      cache?: Keyword.get(options, :sticky_execution, false),
      interval: Keyword.get(options, :metrics_interval_ms, @default_interval_ms),
      published: MapSet.new()
    }

    schedule(state)
    {:ok, state}
  end

  @impl true
  def handle_info(:sample, state) do
    published = observe(state)
    schedule(state)
    {:noreply, %{state | published: MapSet.union(state.published, published)}}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    zero(state)
    :ok
  end

  @doc false
  def sample(state) do
    observe(state)
    :ok
  end

  defp observe(state) do
    published =
      Enum.reduce(@slot_types, MapSet.new(), fn type, published ->
        if sample_slots(state, type), do: MapSet.put(published, {:slots, type}), else: published
      end)

    published = MapSet.union(published, sample_pollers(state))
    sample_cache(state)
    published
  end

  defp schedule(state), do: Process.send_after(self(), :sample, state.interval)

  defp sample_slots(state, type) do
    case status(fn -> SlotSupplier.status(via(state, :"#{type}_slots")) end) do
      {:ok, %{limit: limit} = status} ->
        reserved = Map.get(status, :reserved, Map.get(status, :used, 0))
        used = Map.get(status, :used, 0)
        Metrics.slots(slot_tags(state, type), max(limit - reserved, 0), used)
        true

      _unavailable ->
        false
    end
  end

  defp sample_pollers(%{supervisor: nil}), do: MapSet.new()

  defp sample_pollers(state) do
    case status(fn -> Supervisor.which_children(state.supervisor) end) do
      {:ok, children} ->
        counts = poller_counts(children)

        for {type, sticky?} <- @poller_types, into: MapSet.new() do
          key = if(sticky?, do: :workflow_sticky, else: type)
          Metrics.pollers(poller_tags(state, type, sticky?), Map.get(counts, key, 0))
          {:pollers, type, sticky?}
        end

      _unavailable ->
        MapSet.new()
    end
  end

  defp poller_counts(children) do
    Enum.reduce(children, %{}, fn
      {{Poller, type, _index}, pid, _kind, _modules}, counts when is_pid(pid) ->
        type =
          case type do
            {:dynamic, type} -> type
            type -> type
          end

        Map.update(counts, type, 1, &(&1 + 1))

      _child, counts ->
        counts
    end)
  end

  defp sample_cache(%{cache?: false}), do: :ok

  defp sample_cache(state) do
    case status(fn -> WorkflowCache.status(via(state, :workflow_cache)) end) do
      {:ok, %{size: size}} -> Metrics.cache_size(base_tags(state), size)
      _unavailable -> :ok
    end
  end

  defp status(fun) do
    {:ok, fun.()}
  catch
    :exit, _reason -> :unavailable
  end

  defp zero(state) do
    for type <- @slot_types, published?(state, {:slots, type}) do
      Metrics.slots(slot_tags(state, type), 0, 0)
    end

    for {type, sticky?} <- @poller_types, published?(state, {:pollers, type, sticky?}) do
      Metrics.pollers(poller_tags(state, type, sticky?), 0)
    end

    if state.cache?, do: Metrics.cache_size(base_tags(state), 0)
    :ok
  end

  defp published?(state, series),
    do: MapSet.member?(Map.get(state, :published) || MapSet.new(), series)

  defp base_tags(state), do: %{namespace: state.namespace, task_queue: state.task_queue}

  defp slot_tags(state, type) do
    state
    |> base_tags()
    |> Map.put(:task_type, type)
    |> Map.put(:worker_type, Metrics.worker_type(type))
  end

  defp poller_tags(state, type, sticky?) do
    state
    |> slot_tags(type)
    |> Map.put(:poller_type, Metrics.poller_type(type, sticky?))
  end

  defp via(state, component),
    do: {:via, Registry, {Temporal.Worker.Registry, {state.id, component}}}
end
