defmodule Temporal.Worker.SlotSupplier do
  @moduledoc """
  Concurrency slots shared by all pollers of one Worker and task type.

  The *decision* — may this Worker take another task? — is delegated to a
  `Temporal.Worker.SlotSupplier.Policy`, so it can be a fixed limit, resource-based autoscaling, or
  your own backpressure logic. This process keeps what must not vary: the queue of waiting pollers
  and the monitors on them.

  Those monitors are load-bearing. A poller killed while queued would otherwise be handed a slot it
  can never release, permanently shrinking the Worker's concurrency — a leak that only shows up
  under the shutdown-and-restart cycles that happen in production and never in a test. The process
  that *runs* a task can be monitored the same way: `occupy(server, monitor?: true)` makes the
  caller the slot's holder, so a task killed mid-execution returns its slot instead of stranding it.

      SlotSupplier.start_link(name: name, slots: 100)
      SlotSupplier.start_link(name: name, policy: {ResourceBased, max_slots: 500})

  ## Waiters are re-checked on a timer, not only on release

  A release is not the only thing that can turn a `:full` answer into an `:ok` one. A resource-based
  policy answers from CPU and memory readings and from its own ramp throttle, so a queued waiter
  becomes grantable through the mere passage of time. Handing off only on release therefore pins
  such a Worker at its minimum — every poller that comes back lands inside the throttle window, is
  queued, and is never asked again — and with a minimum of zero it wedges outright. While anything
  is queued this process re-asks the policy every `:retry_interval_ms` (default 10, matching
  `sdk-core`'s retry loop) and stops ticking once the queue drains.

  ## Reserved is not used

  A slot is *reserved* before the poller long-polls and *occupied* only once a task actually comes
  back. The two are far apart: a Worker with 100 idle pollers has 100 reserved slots and zero tasks
  in flight, and reporting that as `temporal_worker_task_slots_used: 100` — which is what counting
  at reserve time does — makes a completely idle Worker look saturated. `sdk-core` stopped counting
  reserved-but-idle slots as used for exactly that reason, so `status/1` reports both numbers and
  `temporal_worker_task_slots_available` is `limit - reserved` while `..._used` is the occupied
  count.
  """

  use GenServer

  alias Temporal.Worker.SlotSupplier.Fixed

  @retry_interval_ms 10

  def start_link(options),
    do: GenServer.start_link(__MODULE__, options, name: Keyword.fetch!(options, :name))

  @doc "Takes a slot, waiting until one is free."
  def acquire(server, slot_info \\ %{}),
    do: GenServer.call(server, {:acquire, slot_info}, :infinity)

  @doc """
  Takes a slot only if one is free right now.

  Eager dispatch needs this: a task offered by the server inline cannot wait behind a queue, so a
  Worker that is already saturated must decline rather than block the caller.
  """
  def try_acquire(server, slot_info \\ %{}),
    do: GenServer.call(server, {:try_acquire, slot_info})

  @doc """
  Marks an already-reserved slot as running a task.

  Called when a poll returns work, not when the poller reserved the slot to go and look for it.

  ## Options

    * `:monitor?` — make the calling process the slot's *holder*. If it dies without releasing, the
      supplier releases the slot for it as `:failed`. Opt-in rather than automatic because it is
      only correct when the same process both occupies and releases: a caller that occupies in one
      process and releases in another would leave a monitor behind and eventually over-release.
  """
  def occupy(server, options \\ []),
    do: GenServer.cast(server, {:occupy, self(), Keyword.get(options, :monitor?, false)})

  @doc """
  Returns a slot. `outcome` lets a policy learn from failures as well as successes.

  Pass `occupied?: true` when the slot had been through `occupy/1`, so the occupancy count is
  released with the reservation. Callers that release without ever having received a task — an
  empty poll, a failed poll — leave it `false`.
  """
  def release(server, outcome \\ :completed, options \\ [])

  def release(server, outcome, options),
    do:
      GenServer.cast(
        server,
        {:release, outcome, Keyword.get(options, :occupied?, false), self()}
      )

  def status(server), do: GenServer.call(server, :status)

  @doc """
  How many tasks have run on this supplier's slots since it started, and how many of them failed.
  """
  @spec totals(GenServer.server()) :: %{processed: non_neg_integer(), failed: non_neg_integer()}
  def totals(server), do: GenServer.call(server, :totals)

  @impl true
  def init(options) do
    {policy, policy_options} = policy(options)
    Code.ensure_loaded!(policy)
    {:ok, policy_state} = policy.init(policy_options)

    {:ok,
     %{
       policy: policy,
       policy_state: policy_state,
       waiting: :queue.new(),
       holders: %{},
       # Tasks that actually ran, as opposed to slots a poller reserved and gave back empty.
       processed: 0,
       failed: 0,
       retry_interval: Keyword.get(options, :retry_interval_ms, @retry_interval_ms),
       retry_timer: nil,
       occupancy?:
         function_exported?(policy, :occupy, 1) and function_exported?(policy, :vacate, 2)
     }}
  end

  defp policy(options) do
    case Keyword.get(options, :policy) do
      nil -> {Fixed, options}
      module when is_atom(module) -> {module, options}
      {module, policy_options} -> {module, policy_options}
    end
  end

  @impl true
  def handle_call({:acquire, slot_info}, from, state) do
    case reserve(state, slot_info) do
      {:ok, state} ->
        {:reply, :ok, state}

      {:full, state} ->
        {pid, _tag} = from
        monitor = Process.monitor(pid)

        {:noreply,
         ensure_retry(%{state | waiting: :queue.in({from, monitor, slot_info}, state.waiting)})}
    end
  end

  def handle_call({:try_acquire, slot_info}, _from, state) do
    case reserve(state, slot_info) do
      {:ok, state} -> {:reply, :ok, state}
      {:full, state} -> {:reply, :full, state}
    end
  end

  def handle_call(:totals, _from, state),
    do: {:reply, %{processed: state.processed, failed: state.failed}, state}

  def handle_call(:status, _from, state) do
    status =
      state.policy_state
      |> state.policy.status()
      |> normalize_status()
      |> Map.put(:waiting, :queue.len(state.waiting))

    {:reply, status, state}
  end

  defp normalize_status(%{used: used} = status), do: Map.put_new(status, :reserved, used)
  defp normalize_status(status), do: status

  @impl true
  def handle_cast({:occupy, holder, monitor?}, state) do
    state = %{state | policy_state: apply_policy(state, :occupy, [state.policy_state])}
    {:noreply, if(monitor?, do: add_holder(state, holder), else: state)}
  end

  def handle_cast({:release, outcome, occupied?, holder}, state) do
    state = drop_holder(state, holder)
    {:noreply, give_back(state, outcome, occupied?)}
  end

  defp give_back(state, outcome, occupied?) do
    state =
      cond do
        not occupied? -> state
        outcome == :failed -> %{state | processed: state.processed + 1, failed: state.failed + 1}
        true -> %{state | processed: state.processed + 1}
      end

    policy_state =
      if occupied?,
        do: apply_policy(state, :vacate, [state.policy_state, outcome]),
        else: state.policy_state

    state = %{state | policy_state: state.policy.release(policy_state, outcome)}

    state
    |> hand_off()
    |> ensure_retry()
  end

  defp add_holder(state, pid) do
    monitor = Process.monitor(pid)
    %{state | holders: Map.update(state.holders, pid, [monitor], &[monitor | &1])}
  end

  defp drop_holder(state, pid) do
    case Map.get(state.holders, pid) do
      nil ->
        state

      [monitor] ->
        Process.demonitor(monitor, [:flush])
        %{state | holders: Map.delete(state.holders, pid)}

      [monitor | rest] ->
        Process.demonitor(monitor, [:flush])
        %{state | holders: Map.put(state.holders, pid, rest)}
    end
  end

  defp take_holder(state, pid, monitor) do
    case Map.get(state.holders, pid) do
      nil ->
        :error

      monitors ->
        if monitor in monitors do
          case List.delete(monitors, monitor) do
            [] -> {:ok, %{state | holders: Map.delete(state.holders, pid)}}
            rest -> {:ok, %{state | holders: Map.put(state.holders, pid, rest)}}
          end
        else
          :error
        end
    end
  end

  defp apply_policy(%{occupancy?: false}, _callback, args), do: hd(args)
  defp apply_policy(state, callback, args), do: apply(state.policy, callback, args)

  @impl true
  def handle_info({:DOWN, monitor, :process, pid, _reason}, state) do
    case take_holder(state, pid, monitor) do
      {:ok, state} ->
        {:noreply, give_back(state, :failed, true)}

      :error ->
        waiting = :queue.filter(fn {_from, queued, _info} -> queued != monitor end, state.waiting)
        {:noreply, %{state | waiting: waiting}}
    end
  end

  def handle_info(:retry_waiting, state) do
    state = %{state | retry_timer: nil}

    {:noreply,
     state
     |> hand_off()
     |> ensure_retry()}
  end

  defp ensure_retry(state) do
    cond do
      state.retry_timer != nil ->
        state

      :queue.is_empty(state.waiting) ->
        state

      true ->
        %{state | retry_timer: Process.send_after(self(), :retry_waiting, state.retry_interval)}
    end
  end

  defp reserve(state, slot_info) do
    case state.policy.try_reserve(state.policy_state, normalize(slot_info)) do
      {:ok, policy_state} -> {:ok, %{state | policy_state: policy_state}}
      {:full, policy_state} -> {:full, %{state | policy_state: policy_state}}
    end
  end

  defp normalize(slot_info) do
    Map.merge(%{type: :activity, task_queue: nil, sticky?: false}, slot_info)
  end

  defp hand_off(state) do
    case :queue.out(state.waiting) do
      {{:value, {{pid, _tag} = from, monitor, slot_info}}, waiting} ->
        if Process.alive?(pid) do
          case reserve(state, slot_info) do
            {:ok, state} ->
              Process.demonitor(monitor, [:flush])
              GenServer.reply(from, :ok)
              hand_off(%{state | waiting: waiting})

            {:full, state} ->
              state
          end
        else
          Process.demonitor(monitor, [:flush])
          hand_off(%{state | waiting: waiting})
        end

      {:empty, _waiting} ->
        state
    end
  end
end
