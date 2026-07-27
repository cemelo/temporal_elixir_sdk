defmodule Temporal.Worker.RateLimiterTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.RateLimiter

  test "allows unlimited work without delay" do
    limiter = start_supervised!({RateLimiter, name: name(), rate: :infinity})
    started_at = System.monotonic_time(:millisecond)

    for _ <- 1..10, do: assert(:ok = RateLimiter.wait(limiter))

    assert System.monotonic_time(:millisecond) - started_at < 200
  end

  test "paces finite-rate callers" do
    limiter = start_supervised!({RateLimiter, name: name(), rate: 20})
    assert :ok = RateLimiter.wait(limiter)
    started_at = System.monotonic_time(:millisecond)
    assert :ok = RateLimiter.wait(limiter)
    assert System.monotonic_time(:millisecond) - started_at >= 30
  end

  test "rejects zero, negative, and malformed rates" do
    for rate <- [0, -1, :invalid] do
      assert_raise ArgumentError, fn -> RateLimiter.init(rate: rate) end
    end
  end

  defp name, do: {:via, Registry, {Temporal.Worker.Registry, make_ref()}}
end
