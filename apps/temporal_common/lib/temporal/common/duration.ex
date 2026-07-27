defmodule Temporal.Common.Duration do
  @moduledoc "Conversion helpers for Temporal protobuf durations."

  @type unit :: :millisecond | :second | :minute | :hour | :day
  @type input :: non_neg_integer() | {number(), unit()} | Google.Protobuf.Duration.t()

  @spec to_milliseconds(input()) :: non_neg_integer()
  def to_milliseconds(%Google.Protobuf.Duration{seconds: seconds, nanos: nanos}) do
    seconds * 1_000 + div(nanos, 1_000_000)
  end

  def to_milliseconds(value) when is_integer(value) and value >= 0, do: value

  def to_milliseconds({value, unit}) when is_number(value) do
    multiplier =
      case unit do
        :millisecond -> 1
        :second -> 1_000
        :minute -> 60_000
        :hour -> 3_600_000
        :day -> 86_400_000
      end

    round(value * multiplier)
  end

  @spec to_proto(nil | input()) :: nil | Google.Protobuf.Duration.t()
  def to_proto(nil), do: nil
  def to_proto(%Google.Protobuf.Duration{} = value), do: value

  def to_proto(value) do
    milliseconds = to_milliseconds(value)

    %Google.Protobuf.Duration{
      seconds: div(milliseconds, 1_000),
      nanos: rem(milliseconds, 1_000) * 1_000_000
    }
  end

  @spec deadline(nil | input()) :: :infinity | integer()
  def deadline(nil), do: :infinity
  def deadline(value), do: System.monotonic_time(:millisecond) + to_milliseconds(value)

  @spec remaining(:infinity | integer()) :: :infinity | non_neg_integer()
  def remaining(:infinity), do: :infinity
  def remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)
end
