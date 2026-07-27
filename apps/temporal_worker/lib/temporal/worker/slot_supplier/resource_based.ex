defmodule Temporal.Worker.SlotSupplier.ResourceBased do
  @moduledoc """
  Grants slots while the machine has headroom, matching `sdk-core`'s resource-based tuner.

  Concurrency scales between `:min_slots` and `:max_slots` according to measured CPU and memory
  utilisation. Below both targets the Worker keeps taking work; above either, it stops issuing new
  slots until utilisation falls.

      Temporal.Worker.start_link(
        tuner: [
          activity: {Temporal.Worker.SlotSupplier.ResourceBased,
                     target_cpu_usage: 0.8, max_slots: 500}
        ]
      )

  ## Options

    * `:target_memory_usage` — fraction of system memory to stay under (default `0.8`)
    * `:target_cpu_usage` — fraction of CPU to stay under (default `0.9`)
    * `:min_slots` — always grant at least this many (default `1`)
    * `:max_slots` — never grant more than this many (default `1000`)
    * `:ramp_throttle_ms` — minimum gap between grants once above `:min_slots` (default `100`)
    * `:sampler` — zero-arity function returning `%{cpu: float, memory: float}`; defaults to
      `:os_mon`. Injectable so tests are deterministic — real load would make them flaky.

  ## `:os_mon`

  Readings come from `:cpu_sup` and `:memsup`, which require the `:os_mon` application. If it is
  not running, `init/1` raises with instructions rather than silently degrading to a fixed limit —
  a Worker that thinks it is autoscaling but is not is worse than one configured not to.

  `ramp_throttle_ms` exists because utilisation is a lagging signal: without it, a Worker sees an
  idle machine and grants hundreds of slots in a burst before the first task's load registers.
  """

  @behaviour Temporal.Worker.SlotSupplier.Policy

  @defaults [
    target_memory_usage: 0.8,
    target_cpu_usage: 0.9,
    min_slots: 1,
    max_slots: 1000,
    ramp_throttle_ms: 100
  ]

  @impl true
  def init(options) do
    config = Keyword.merge(@defaults, Keyword.take(options, Keyword.keys(@defaults)))
    sampler = Keyword.get(options, :sampler) || default_sampler()

    validate!(config)

    {:ok,
     %{
       config: Map.new(config),
       sampler: sampler,
       reserved: 0,
       used: 0,
       last_grant_ms: nil
     }}
  end

  @impl true
  def try_reserve(state, _slot_info) do
    cond do
      state.reserved >= state.config.max_slots -> {:full, state}
      state.reserved < state.config.min_slots -> {:ok, grant(state)}
      throttled?(state) -> {:full, state}
      headroom?(state) -> {:ok, grant(state)}
      true -> {:full, state}
    end
  end

  @impl true
  def occupy(state), do: %{state | used: state.used + 1}

  @impl true
  def vacate(state, _outcome), do: %{state | used: max(state.used - 1, 0)}

  @impl true
  def release(state, _outcome), do: %{state | reserved: max(state.reserved - 1, 0)}

  @impl true
  def status(state) do
    %{
      limit: state.config.max_slots,
      reserved: state.reserved,
      used: state.used,
      min: state.config.min_slots
    }
  end

  defp grant(state),
    do: %{
      state
      | reserved: state.reserved + 1,
        last_grant_ms: System.monotonic_time(:millisecond)
    }

  defp throttled?(%{last_grant_ms: nil}), do: false

  defp throttled?(state) do
    System.monotonic_time(:millisecond) - state.last_grant_ms < state.config.ramp_throttle_ms
  end

  defp headroom?(state) do
    %{cpu: cpu, memory: memory} = state.sampler.()

    cpu < state.config.target_cpu_usage and memory < state.config.target_memory_usage
  end

  defp validate!(config) do
    if config[:min_slots] > config[:max_slots] do
      raise ArgumentError,
            ":min_slots (#{config[:min_slots]}) must not exceed :max_slots (#{config[:max_slots]})"
    end

    for key <- [:target_cpu_usage, :target_memory_usage] do
      value = config[key]

      unless is_number(value) and value > 0 and value <= 1 do
        raise ArgumentError,
              "#{inspect(key)} must be a fraction in (0, 1], got: #{inspect(value)}"
      end
    end

    :ok
  end

  defp default_sampler do
    unless Code.ensure_loaded?(:cpu_sup) and Process.whereis(:os_mon_sup) do
      raise ArgumentError, """
      #{inspect(__MODULE__)} needs the :os_mon application for CPU and memory readings.

      Add it to your application's :extra_applications:

          def application, do: [extra_applications: [:os_mon]]

      Or pass a :sampler function returning %{cpu: float, memory: float}.
      """
    end

    fn -> %{cpu: cpu_usage(), memory: memory_usage()} end
  end

  defp cpu_usage do
    case apply(:cpu_sup, :util, []) do
      busy when is_number(busy) -> busy / 100
      _other -> 0.0
    end
  end

  defp memory_usage do
    data = apply(:memsup, :get_system_memory_data, [])
    total = Keyword.get(data, :total_memory) || Keyword.get(data, :system_total_memory)
    free = Keyword.get(data, :free_memory, 0)

    if is_integer(total) and total > 0, do: (total - free) / total, else: 0.0
  end
end
