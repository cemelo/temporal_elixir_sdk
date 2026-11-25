defmodule Temporal.Worker.PollerScaler do
  @moduledoc """
  Adds and removes pollers according to the server's scaling hints.

  Poll responses carry a `poller_scaling_decision` — the server telling this Worker it is
  under-polling a busy queue or over-polling an idle one. A static poller count ignores that, so a
  Worker either wastes long-poll slots on a quiet queue or leaves work sitting on a busy one.

  ## Asymmetry

  Scale-up is immediate; scale-down is throttled (`:scale_down_interval_ms`, default 30s). A brief
  lull should not tear down capacity that is about to be needed, and adding pollers back costs a
  round trip.

  Removal is cooperative: a poller is asked to stop after its current long poll returns rather than
  being killed, so an in-flight task is never dropped on the floor.

  ## What this scaler owns

  Only the pollers it started itself. The Worker supervisor declares a static set of pollers up
  front, and those are not this process's to remove: `Supervisor.delete_child/2` takes a child out
  of the declaration permanently, so a poller removed that way would never come back — not on the
  next scale-up, not on a restart. Dynamically added pollers therefore get their own child-spec id
  namespace, and the statically configured count is a hard floor on scale-down independent of
  `:min_pollers`.

  Sticky Workflow pollers do not participate. A hint carried on a sticky poll is about this Worker's
  own sticky queue, and the only lever here is the shared normal-queue poller count — answering a
  sticky signal by adding a normal-queue poller would be answering the wrong question.

  ## Counts are read, not remembered

  This is a supervised child, so its own restart is a normal event and its state does not survive
  one. A remembered count would come back saying one poller while three were running: scale-down
  would believe it was already at the floor and scale-up would walk into indices that already exist,
  leaving the scaler inert and the extra pollers stranded for the life of the Worker. Every decision
  therefore counts the supervisor's children first. The same reconciliation covers a partial start
  or stop failure, which desynchronises a remembered count in exactly the same way.

  ## Enabling

  `poller_autoscaling: true` turns it on, and `poller_autoscaling: false` keeps it off.

  A Worker that sets neither that option nor any poller count (`:workflow_pollers`,
  `:activity_pollers`, `:nexus_pollers`) is enrolled automatically when its Namespace advertises
  the `poller_autoscaling_auto_enroll` capability — the server's way of making autoscaling the
  default — with up to 100 pollers per task type. Otherwise it keeps its fixed pollers.
  """

  use GenServer

  require Logger

  alias Temporal.Worker.Poller

  @defaults [
    min_pollers: 1,
    max_pollers: 10,
    scale_down_interval_ms: 30_000
  ]

  # The bounds the other SDKs use when the server, not the user, turned autoscaling on.
  @auto_enroll_defaults [
    min_pollers: 1,
    max_pollers: 100,
    scale_down_interval_ms: 30_000
  ]

  def start_link(options),
    do: GenServer.start_link(__MODULE__, options, name: Keyword.fetch!(options, :name))

  @doc "Reports a scaling decision observed on a poll response."
  def report(nil, _type, _decision), do: :ok
  def report(_scaler, _type, nil), do: :ok

  def report(scaler, type, %{poll_request_delta_suggestion: delta}) when is_integer(delta) do
    GenServer.cast(scaler, {:decision, type, delta})
  end

  def report(_scaler, _type, _decision), do: :ok

  @doc false
  def status(scaler), do: GenServer.call(scaler, :status)

  @doc """
  The poller count this scaler is currently holding per task type, or `%{}` while it is not
  scaling. Reported to the server on polls and in Worker heartbeats.
  """
  @spec targets(GenServer.server()) :: %{optional(atom()) => non_neg_integer()}
  def targets(scaler), do: GenServer.call(scaler, :targets, 1_000)

  @doc """
  Tells the scaler what the Namespace advertises.

  A scaler started for a Worker that left its pollers unconfigured stays idle until the Namespace
  says Workers should enrol in autoscaling by default; this is how it finds out.
  """
  @spec namespace_info(GenServer.server(), Temporal.Worker.NamespaceInfo.t()) :: :ok
  def namespace_info(scaler, info), do: GenServer.cast(scaler, {:namespace_info, info})

  @impl true
  def init(options) do
    auto_enroll? = Keyword.get(options, :auto_enroll?, false)
    defaults = if auto_enroll?, do: @auto_enroll_defaults, else: @defaults
    config = Keyword.merge(defaults, Keyword.take(options, Keyword.keys(@defaults)))
    static_counts = Map.new(Keyword.get(options, :static_counts, %{}))

    {:ok,
     %{
       supervisor: Keyword.fetch!(options, :supervisor),
       worker_options: Keyword.fetch!(options, :worker_options),
       poller_module: Keyword.get(options, :poller_module, Poller),
       config: Map.new(config),
       active?: Keyword.get(options, :active?, true),
       auto_enroll?: auto_enroll?,
       static_counts: static_counts,
       counts: static_counts,
       last_scale_down: %{}
     }}
  end

  @impl true
  def handle_call(:status, _from, state) do
    state = reconcile(state)
    {:reply, state.counts, state}
  end

  def handle_call(:targets, _from, %{active?: false} = state), do: {:reply, %{}, state}

  def handle_call(:targets, _from, state) do
    state = reconcile(state)
    {:reply, state.counts, state}
  end

  @impl true
  def handle_cast({:namespace_info, info}, state) do
    enrol? =
      state.auto_enroll? and
        Temporal.Worker.NamespaceInfo.capability?(info, :poller_autoscaling_auto_enroll)

    {:noreply, if(enrol?, do: %{state | active?: true}, else: state)}
  end

  # An idle scaler ignores hints: the Worker asked for a fixed number of pollers, or the
  # Namespace has not said autoscaling should be the default.
  def handle_cast({:decision, _type, _delta}, %{active?: false} = state), do: {:noreply, state}

  def handle_cast({:decision, type, delta}, state) when delta > 0 do
    {:noreply, state |> reconcile() |> scale_up(type, delta)}
  end

  def handle_cast({:decision, type, delta}, state) when delta < 0 do
    {:noreply, state |> reconcile() |> scale_down(type, abs(delta))}
  end

  def handle_cast({:decision, _type, _delta}, state), do: {:noreply, state}

  defp reconcile(state) do
    case children(state.supervisor) do
      {:ok, children} ->
        %{state | counts: count_pollers(state.poller_module, children)}

      :unavailable ->
        state
    end
  end

  defp children(supervisor) do
    {:ok, Supervisor.which_children(supervisor)}
  catch
    :exit, _dead_or_shutting_down -> :unavailable
  end

  defp count_pollers(poller_module, children) do
    Enum.reduce(children, %{}, fn
      {{module, type, _index}, pid, _kind, _modules}, counts
      when module == poller_module and is_pid(pid) ->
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

  defp scale_up(state, type, delta) do
    current = Map.get(state.counts, type, 0)
    target = min(current + delta, state.config.max_pollers)

    Enum.reduce(current..(target - 1)//1, state, fn index, acc ->
      start_poller(acc, type, index + 1)
    end)
  end

  defp scale_down(state, type, delta) do
    if throttled?(state, type) do
      state
    else
      current = Map.get(state.counts, type, 0)
      target = max(current - delta, floor_for(state, type))

      scaled =
        Enum.reduce(current..(target + 1)//-1, state, fn index, acc ->
          stop_poller(acc, type, index)
        end)

      if Map.get(scaled.counts, type, 0) < current do
        %{
          scaled
          | last_scale_down:
              Map.put(scaled.last_scale_down, type, System.monotonic_time(:millisecond))
        }
      else
        scaled
      end
    end
  end

  defp floor_for(state, type),
    do: max(state.config.min_pollers, Map.get(state.static_counts, type, 0))

  defp throttled?(state, type) do
    case Map.get(state.last_scale_down, type) do
      nil ->
        false

      at ->
        System.monotonic_time(:millisecond) - at < state.config.scale_down_interval_ms
    end
  end

  defp start_poller(state, type, index) do
    id = child_id(state, type, index)

    spec =
      Supervisor.child_spec(
        {state.poller_module, Keyword.merge(state.worker_options, type: type, poller_id: index)},
        id: id,
        shutdown: :brutal_kill
      )

    case Supervisor.start_child(state.supervisor, spec) do
      {:ok, _pid} ->
        added(state, type)

      {:error, {:already_started, _pid}} ->
        added(state, type)

      {:error, :already_present} ->
        restart_poller(state, type, id)

      {:error, reason} ->
        log_and_keep(state, "start", type, reason)
    end
  end

  defp restart_poller(state, type, id) do
    case Supervisor.restart_child(state.supervisor, id) do
      {:ok, _pid} -> added(state, type)
      {:ok, _pid, _info} -> added(state, type)
      {:error, :running} -> added(state, type)
      {:error, reason} -> log_and_keep(state, "start", type, reason)
    end
  end

  defp added(state, type), do: %{state | counts: Map.update(state.counts, type, 1, &(&1 + 1))}

  defp child_id(state, type, index), do: {state.poller_module, {:dynamic, type}, index}

  defp stop_poller(state, type, index) do
    id = child_id(state, type, index)

    with :ok <- Supervisor.terminate_child(state.supervisor, id),
         :ok <- Supervisor.delete_child(state.supervisor, id) do
      %{state | counts: Map.update(state.counts, type, 0, &max(&1 - 1, 0))}
    else
      {:error, reason} -> log_and_keep(state, "stop", type, reason)
    end
  end

  defp log_and_keep(state, action, type, reason) do
    Logger.warning(
      "Temporal poller autoscaling could not #{action} a #{type} poller: #{inspect(reason)}"
    )

    state
  end

  @doc false
  def defaults, do: @defaults
end
