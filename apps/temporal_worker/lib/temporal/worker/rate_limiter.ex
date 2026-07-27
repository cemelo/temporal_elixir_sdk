defmodule Temporal.Worker.RateLimiter do
  @moduledoc false
  use GenServer

  def start_link(options),
    do: GenServer.start_link(__MODULE__, options, name: Keyword.fetch!(options, :name))

  def wait(server), do: GenServer.call(server, :wait, :infinity)

  @impl true
  def init(options) do
    rate = Keyword.get(options, :rate, :infinity)

    unless rate == :infinity or (is_number(rate) and rate > 0) do
      raise ArgumentError, "rate must be :infinity or a positive number, got: #{inspect(rate)}"
    end

    {:ok, %{rate: rate, next_at: System.monotonic_time(:microsecond)}}
  end

  @impl true
  def handle_call(:wait, _from, %{rate: :infinity} = state), do: {:reply, :ok, state}

  def handle_call(:wait, _from, state) do
    interval = round(1_000_000 / state.rate)
    now = System.monotonic_time(:microsecond)
    wait = max(state.next_at - now, 0)
    if wait > 0, do: Process.sleep(div(wait + 999, 1_000))
    next_at = max(now, state.next_at) + interval
    {:reply, :ok, %{state | next_at: next_at}}
  end
end
