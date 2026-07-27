defmodule Temporal.Worker.SlotSupplier.Fixed do
  @moduledoc """
  A fixed concurrency limit — the default, and the right choice when you know your capacity.

  Predictable and free to evaluate. Use `Temporal.Worker.SlotSupplier.ResourceBased` when capacity
  varies with the work rather than the machine.
  """

  @behaviour Temporal.Worker.SlotSupplier.Policy

  @impl true
  def init(options) do
    limit = Keyword.get(options, :max) || Keyword.fetch!(options, :slots)
    {:ok, %{limit: limit, reserved: 0, used: 0}}
  end

  @impl true
  def try_reserve(%{reserved: reserved, limit: limit} = state, _slot_info) when reserved < limit,
    do: {:ok, %{state | reserved: reserved + 1}}

  def try_reserve(state, _slot_info), do: {:full, state}

  @impl true
  def occupy(state), do: %{state | used: state.used + 1}

  @impl true
  def vacate(state, _outcome), do: %{state | used: max(state.used - 1, 0)}

  @impl true
  def release(state, _outcome), do: %{state | reserved: max(state.reserved - 1, 0)}

  @impl true
  def status(state), do: %{limit: state.limit, reserved: state.reserved, used: state.used}
end
