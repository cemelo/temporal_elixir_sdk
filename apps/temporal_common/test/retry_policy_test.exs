defmodule Temporal.Common.RetryPolicyTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.RetryPolicy

  test "accepts a valid policy" do
    proto =
      RetryPolicy.to_proto(
        initial_interval: {1, :second},
        backoff_coefficient: 2.0,
        maximum_interval: {10, :second},
        maximum_attempts: 5
      )

    assert proto.backoff_coefficient == 2.0
    assert proto.maximum_attempts == 5
  end

  test "maximum_attempts: 0 means unlimited and is legal" do
    proto = RetryPolicy.to_proto(maximum_attempts: 0)

    assert proto.maximum_attempts == 0
  end

  test "a backoff coefficient of exactly 1.0 is legal" do
    proto = RetryPolicy.to_proto(backoff_coefficient: 1.0)

    assert proto.backoff_coefficient == 1.0
  end

  test "equal initial and maximum intervals are legal" do
    proto =
      RetryPolicy.to_proto(initial_interval: {5, :second}, maximum_interval: {5, :second})

    assert proto.maximum_interval.seconds == 5
  end

  test "rejects a backoff coefficient below 1.0" do
    assert_raise ArgumentError, ~r/backoff_coefficient must be >= 1\.0/, fn ->
      RetryPolicy.to_proto(backoff_coefficient: 0.5)
    end
  end

  test "rejects a zero initial interval" do
    assert_raise ArgumentError, ~r/initial_interval must be positive/, fn ->
      RetryPolicy.to_proto(initial_interval: {0, :second})
    end
  end

  test "rejects a negative initial interval" do
    assert_raise ArgumentError, ~r/initial_interval must be positive/, fn ->
      RetryPolicy.to_proto(initial_interval: {-1, :second})
    end
  end

  test "rejects a zero maximum interval" do
    assert_raise ArgumentError, ~r/maximum_interval must be positive/, fn ->
      RetryPolicy.to_proto(maximum_interval: {0, :second})
    end
  end

  test "rejects an inverted min/max interval" do
    assert_raise ArgumentError, ~r/maximum_interval must be >= initial_interval/, fn ->
      RetryPolicy.to_proto(initial_interval: {10, :second}, maximum_interval: {1, :second})
    end
  end

  test "rejects negative maximum_attempts" do
    assert_raise ArgumentError, ~r/maximum_attempts must be >= 0/, fn ->
      RetryPolicy.to_proto(maximum_attempts: -1)
    end
  end

  test "validates a struct as well as a keyword list" do
    assert_raise ArgumentError, ~r/backoff_coefficient must be >= 1\.0/, fn ->
      RetryPolicy.to_proto(%RetryPolicy{backoff_coefficient: 0.1})
    end
  end

  test "nil policy passes through" do
    assert RetryPolicy.to_proto(nil) == nil
  end
end
