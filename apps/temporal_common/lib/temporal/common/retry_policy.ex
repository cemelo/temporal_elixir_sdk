defmodule Temporal.Common.RetryPolicy do
  @moduledoc "Typed conversion of SDK retry policy options to Temporal protobuf."

  alias Temporal.Common.Duration

  @type t :: %__MODULE__{
          initial_interval: Duration.input(),
          backoff_coefficient: float(),
          maximum_interval: nil | Duration.input(),
          maximum_attempts: non_neg_integer(),
          non_retryable_error_types: [String.t()]
        }

  defstruct initial_interval: {1, :second},
            backoff_coefficient: 2.0,
            maximum_interval: nil,
            maximum_attempts: 0,
            non_retryable_error_types: []

  @spec to_proto(nil | t() | keyword() | map()) :: nil | Temporal.Api.Common.V1.RetryPolicy.t()
  def to_proto(nil), do: nil
  def to_proto(%Temporal.Api.Common.V1.RetryPolicy{} = policy), do: policy
  def to_proto(options) when is_list(options), do: options |> Map.new() |> to_proto()

  def to_proto(%__MODULE__{} = policy), do: policy |> Map.from_struct() |> to_proto()

  def to_proto(options) when is_map(options) do
    validate!(options)

    %Temporal.Api.Common.V1.RetryPolicy{
      initial_interval: Duration.to_proto(Map.get(options, :initial_interval, {1, :second})),
      backoff_coefficient: Map.get(options, :backoff_coefficient, 2.0),
      maximum_interval: Duration.to_proto(Map.get(options, :maximum_interval)),
      maximum_attempts: Map.get(options, :maximum_attempts, 0),
      non_retryable_error_types: Map.get(options, :non_retryable_error_types, [])
    }
  end

  @doc """
  Raises `ArgumentError` if the policy is malformed.

  Matches TypeScript's `compileRetryPolicy`. `maximum_attempts: 0` means unlimited and is legal.

  Raising rather than returning a tuple is deliberate: `to_proto/1` is called deep inside option
  construction where a tuple would have to be threaded through a dozen call sites, and a malformed
  retry policy is a programming error rather than a runtime condition.
  """
  @spec validate!(map()) :: :ok
  def validate!(options) do
    initial = milliseconds(Map.get(options, :initial_interval, {1, :second}))
    maximum = milliseconds(Map.get(options, :maximum_interval))
    coefficient = Map.get(options, :backoff_coefficient, 2.0)
    attempts = Map.get(options, :maximum_attempts, 0)

    if coefficient < 1.0 do
      raise ArgumentError, "backoff_coefficient must be >= 1.0, got: #{inspect(coefficient)}"
    end

    if is_integer(initial) and initial <= 0 do
      raise ArgumentError, "initial_interval must be positive, got: #{initial}ms"
    end

    if is_integer(maximum) and maximum <= 0 do
      raise ArgumentError, "maximum_interval must be positive, got: #{maximum}ms"
    end

    if is_integer(initial) and is_integer(maximum) and maximum < initial do
      raise ArgumentError,
            "maximum_interval must be >= initial_interval, got: #{maximum}ms < #{initial}ms"
    end

    if attempts < 0 do
      raise ArgumentError, "maximum_attempts must be >= 0, got: #{inspect(attempts)}"
    end

    :ok
  end

  defp milliseconds(nil), do: nil

  # Preserve negative integers so validation can report the intended error.
  defp milliseconds(value) when is_integer(value) and value < 0, do: value

  defp milliseconds(value) do
    Duration.to_milliseconds(value)
  rescue
    FunctionClauseError -> nil
  end
end
