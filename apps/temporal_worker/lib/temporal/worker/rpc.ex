defmodule Temporal.Worker.RPC do
  @moduledoc """
  Internal delivery helper for outbound Worker task responses.

  Response delivery retries only transient `GRPC.RPCError` statuses and always reuses the request
  value supplied by the executor. The initial call counts as one attempt, and retry delays double
  up to the configured maximum.

  Executors may use the internal `:task_response_retry` worker option with these settings:

    * `:max_attempts` - total calls including the initial call (default: `5`)
    * `:initial_backoff_ms` - delay before the first retry (default: `100`)
    * `:max_backoff_ms` - upper bound for each retry delay (default: `1_000`)

  All settings must be positive integers. Unknown settings are rejected, and `:max_backoff_ms`
  must be at least `:initial_backoff_ms`. The helper consumes `:task_response_retry` and does not
  forward it to `Temporal.Client.Service` or its interceptors.
  """

  alias Temporal.Client.{Connection, Service}

  @retry_option :task_response_retry
  @retry_keys [:max_attempts, :initial_backoff_ms, :max_backoff_ms]
  @retryable_statuses [4, 13, 14]
  @default_max_attempts 5
  @default_initial_backoff_ms 100
  @default_max_backoff_ms 1_000

  @spec respond(Connection.t(), atom(), struct(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def respond(connection, rpc, request, options) do
    {max_attempts, initial_backoff_ms, max_backoff_ms} =
      options
      |> Keyword.get(@retry_option, [])
      |> retry_config()

    service_options = Keyword.delete(options, @retry_option)

    attempt(
      connection,
      rpc,
      request,
      service_options,
      max_attempts,
      initial_backoff_ms,
      max_backoff_ms
    )
  end

  @doc false
  @spec retryable?(term()) :: boolean()
  def retryable?(%GRPC.RPCError{status: status}), do: status in @retryable_statuses
  def retryable?(_reason), do: false

  defp attempt(
         connection,
         rpc,
         request,
         service_options,
         attempts_left,
         backoff_ms,
         max_backoff_ms
       ) do
    case Service.rpc(connection, :workflow, rpc, request, service_options) do
      {:error, reason} = error ->
        if attempts_left > 1 and retryable?(reason) do
          Process.sleep(backoff_ms)

          attempt(
            connection,
            rpc,
            request,
            service_options,
            attempts_left - 1,
            min(backoff_ms * 2, max_backoff_ms),
            max_backoff_ms
          )
        else
          error
        end

      result ->
        result
    end
  end

  defp retry_config(options) when is_list(options) do
    validate_retry_options!(options)

    max_attempts =
      options
      |> Keyword.get(:max_attempts, @default_max_attempts)
      |> positive_integer!(:max_attempts)

    initial_backoff_ms =
      options
      |> Keyword.get(:initial_backoff_ms, @default_initial_backoff_ms)
      |> positive_integer!(:initial_backoff_ms)

    max_backoff_ms =
      options
      |> Keyword.get(:max_backoff_ms, @default_max_backoff_ms)
      |> positive_integer!(:max_backoff_ms)

    if max_backoff_ms < initial_backoff_ms do
      raise ArgumentError,
            ":task_response_retry :max_backoff_ms must be greater than or equal to " <>
              ":initial_backoff_ms"
    end

    {max_attempts, initial_backoff_ms, max_backoff_ms}
  end

  defp retry_config(options), do: invalid_retry_options!(options)

  defp validate_retry_options!(options) do
    unless Keyword.keyword?(options), do: invalid_retry_options!(options)

    unknown_keys =
      options
      |> Keyword.keys()
      |> Enum.reject(&(&1 in @retry_keys))
      |> Enum.uniq()

    if unknown_keys != [] do
      raise ArgumentError,
            ":task_response_retry contains unknown options: #{inspect(unknown_keys)}"
    end
  end

  defp invalid_retry_options!(options) do
    raise ArgumentError,
          ":task_response_retry must be a keyword list, got: #{inspect(options)}"
  end

  defp positive_integer!(value, _name) when is_integer(value) and value > 0, do: value

  defp positive_integer!(value, name) do
    raise ArgumentError,
          ":task_response_retry #{inspect(name)} must be a positive integer, got: " <>
            inspect(value)
  end
end
