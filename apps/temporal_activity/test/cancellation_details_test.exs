defmodule Temporal.Activity.CancellationDetailsTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.CancellationDetails

  test "exposes the six cross-SDK reasons" do
    assert CancellationDetails.reasons() == [
             :cancel_requested,
             :not_found,
             :timed_out,
             :worker_shutdown,
             :paused,
             :reset
           ]
  end

  describe "new!/1" do
    test "accepts each canonical reason" do
      for reason <- CancellationDetails.reasons() do
        assert %CancellationDetails{reason: ^reason} = CancellationDetails.new!(reason)
      end
    end

    test "accepts a keyword list with a message" do
      assert %CancellationDetails{reason: :paused, message: "by operator"} =
               CancellationDetails.new!(reason: :paused, message: "by operator")
    end

    test "is idempotent on a struct" do
      details = CancellationDetails.new!(:reset)

      assert CancellationDetails.new!(details) == details
    end

    test "maps the legacy :requested alias" do
      assert %CancellationDetails{reason: :cancel_requested} =
               CancellationDetails.new!(:requested)
    end

    test "raises on an unknown reason rather than inventing one" do
      assert_raise ArgumentError, ~r/unknown Activity cancellation reason: :unit_test/, fn ->
        CancellationDetails.new!(:unit_test)
      end
    end
  end

  describe "independent flags" do
    test "a reason sets the matching flag" do
      for reason <- CancellationDetails.reasons() do
        assert CancellationDetails.new!(reason) |> CancellationDetails.flag?(reason)
      end
    end

    test "flags can be set directly, and produce the same value as the reason" do
      assert CancellationDetails.new!(paused: true) == CancellationDetails.new!(:paused)
    end

    test "a local timeout reports timed_out and not_found together, as core does" do
      details = CancellationDetails.new!(:timed_out)

      assert details.timed_out
      assert details.not_found
      assert CancellationDetails.flags(details) == [:timed_out, :not_found]
    end

    test "several independent causes coexist, and reason names the most specific" do
      details = CancellationDetails.new!(not_found: true, worker_shutdown: true)

      assert details.not_found
      assert details.worker_shutdown
      refute details.cancel_requested
      assert details.reason == :worker_shutdown
    end

    test "an explicit cancel outranks the states that merely imply one" do
      details = CancellationDetails.new!(cancel_requested: true, paused: true, reset: true)

      assert details.reason == :cancel_requested
      assert CancellationDetails.flags(details) == [:cancel_requested, :reset, :paused]
    end

    test "a hand-built struct with only a reason still reports its flag" do
      assert CancellationDetails.new!(%CancellationDetails{reason: :worker_shutdown}).worker_shutdown
    end

    test "describe/1 names every cause, not just the winning one" do
      assert CancellationDetails.describe(CancellationDetails.new!(:timed_out)) ==
               "timed_out, not_found"

      assert CancellationDetails.describe(CancellationDetails.new!(:paused)) == "paused"

      assert CancellationDetails.describe(
               CancellationDetails.new!(reason: :paused, message: "by operator")
             ) == "paused (by operator)"
    end
  end

  describe "from_term/1" do
    test "recognises canonical reasons" do
      assert %CancellationDetails{reason: :worker_shutdown, message: nil} =
               CancellationDetails.from_term(:worker_shutdown)
    end

    test "degrades an unknown term instead of raising" do
      assert %CancellationDetails{reason: :cancel_requested, message: ":during_sleep"} =
               CancellationDetails.from_term(:during_sleep)
    end

    test "degrades a non-atom term" do
      assert %CancellationDetails{reason: :cancel_requested, message: message} =
               CancellationDetails.from_term({:weird, 1})

      assert message =~ "weird"
    end

    test "nil is a plain cancellation request" do
      assert %CancellationDetails{reason: :cancel_requested, message: nil} =
               CancellationDetails.from_term(nil)
    end
  end
end
