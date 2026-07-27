defmodule Temporal.Cloud.Client do
  @moduledoc """
  Generic Temporal Cloud Operations API gRPC client.

  ## Scoped context

  `with_context/3` applies a deadline, metadata, or cancellation to every call in a block —
  including the polling inside `Temporal.Cloud.Service.await/3`, which is the case that matters,
  since an unbounded `await` is the most likely way a Cloud call hangs a caller.

      Temporal.Cloud.Client.with_context(client, [deadline: {30, :second}], fn client ->
        {:ok, namespace} = Temporal.Cloud.Namespaces.create(client, params)
        Temporal.Cloud.Service.await(client, namespace.async_operation_id)
      end)

  A scoped deadline is a ceiling, not an override: a shorter per-call timeout wins, a longer one is
  clamped. Anything else would make the scope's guarantee meaningless.

  ## Credential rotation

  `:api_key` accepts a zero-arity function as well as a string, with the same meaning it has on
  `Temporal.Client.Connection`: the function is called for every request. Cloud API keys expire, so
  a long-lived automation process that resolved its key once at construction stops working the
  moment the key rotates.

  A caller that supplies its own `authorization` metadata — at `connect/1`, in a `with_context/3`
  scope, or on a single call — keeps it. The configured key fills the header in only when nothing
  more specific has.

  ## Retries

  Transient failures retry through `Temporal.Common.Retry`, the same implementation the main client
  uses, with one Cloud-specific adjustment: a mutating call retries **only** when it carries an
  async operation id, since the Cloud API uses that for idempotency and a retried create would
  otherwise duplicate a namespace or an API key.
  """

  @default_keepalive 30_000

  @unsupported_http2_options [:keepalive_timeout, :http2_max_pings_without_data]

  @enforce_keys [:channel, :api_key]
  defstruct [
    :channel,
    :api_key,
    :target,
    metadata: %{},
    timeout: 15_000,
    deadline: nil,
    cancellation: nil,
    retry: nil,
    stub: Temporal.Api.Cloud.Cloudservice.V1.CloudService.Stub
  ]

  def connect(options) do
    api_key = Keyword.fetch!(options, :api_key)

    unless is_binary(api_key) or is_function(api_key, 0) do
      raise ArgumentError,
            ":api_key must be a string or a zero-arity function, got: #{inspect(api_key)}"
    end

    target = Keyword.get(options, :target, "https://saas-api.tmprl.cloud:443")
    credential = GRPC.Credential.new(ssl: [verify: :verify_peer, cacertfile: CAStore.file_path()])

    with {:ok, channel} <-
           GRPC.Stub.connect(target, [cred: credential] ++ channel_options(options)) do
      {:ok,
       %__MODULE__{
         channel: channel,
         api_key: api_key,
         target: target,
         metadata: Map.new(Keyword.get(options, :metadata, %{})),
         timeout: Keyword.get(options, :timeout, 15_000),
         retry: Temporal.Common.Retry.config(Keyword.get(options, :retry)),
         stub: Keyword.get(options, :stub, Temporal.Api.Cloud.Cloudservice.V1.CloudService.Stub)
       }}
    end
  end

  @doc """
  The transport options `connect/1` derives.

  Exposed so the derived keepalive and channel arguments can be asserted without opening a socket.
  There is no message-size option: the `grpc` library exposes none client-side, and passing one
  raises `unknown keys` from `GRPC.Stub.connect`.
  """
  @spec channel_options(keyword()) :: keyword()
  def channel_options(options) do
    for option <- @unsupported_http2_options, Keyword.has_key?(options, option) do
      raise ArgumentError, """
      #{inspect(option)} is not a supported option: gun rejects it and the connection fails to \
      open. Use :keepalive_tolerance, which bounds patience in unacknowledged pings rather than \
      in milliseconds.\
      """
    end

    http2_opts =
      case Keyword.get(options, :keepalive, @default_keepalive) do
        interval when interval in [nil, false] ->
          %{}

        interval ->
          case Keyword.get(options, :keepalive_tolerance) do
            nil -> %{keepalive: interval}
            tolerance -> %{keepalive: interval, keepalive_tolerance: tolerance}
          end
      end

    adapter_opts =
      options
      |> Keyword.get(:channel_args, [])
      |> Keyword.put(:http2_opts, http2_opts)

    [adapter_opts: adapter_opts]
  end

  @doc """
  Calls a Cloud Operations service stub.

  `stub` defaults to the client's configured stub; pass one explicitly to reach a different
  generated service.
  """
  def rpc(client, stub \\ nil, operation, request, options \\ []) do
    stub = stub || client.stub

    metadata =
      client.metadata
      |> Map.merge(Map.new(Keyword.get(options, :metadata, %{})))
      |> authorize(client.api_key)

    call_options = [
      metadata: metadata,
      timeout: effective_timeout(client, options)
    ]

    cancelled? =
      case client.cancellation do
        nil -> false
        token -> not Process.alive?(token)
      end

    if cancelled? do
      {:error, :cancelled}
    else
      Temporal.Common.Retry.run(
        retry_config(client, operation, request),
        operation,
        request,
        fn ->
          apply(stub, operation, [client.channel, request, call_options])
        end
      )
    end
  end

  @doc """
  Runs `fun` with a deadline, metadata, or cancellation applied to every call inside it.
  """
  @spec with_context(struct(), keyword(), (struct() -> result)) :: result when result: term()
  def with_context(%__MODULE__{} = client, options, fun) when is_function(fun, 1) do
    deadline =
      case Keyword.get(options, :deadline) do
        nil ->
          client.deadline

        duration ->
          System.monotonic_time(:millisecond) + Temporal.Common.Duration.to_milliseconds(duration)
      end

    scoped = %{
      client
      | deadline: deadline,
        metadata: Map.merge(client.metadata, Map.new(Keyword.get(options, :metadata, %{}))),
        cancellation: Keyword.get(options, :cancellation, client.cancellation)
    }

    fun.(scoped)
  end

  @doc """
  A token that cancels every call made with the client it is attached to.

  A monitorable process, matching the idiom `Temporal.Activity.Context.cancellation_token/0` uses,
  so there is one cancellation mechanism to learn rather than two. Implemented locally rather than
  shared, because a dependency from the Cloud client on the Activity app would invert the
  architecture for the sake of fifteen lines.
  """
  @spec cancellation_token() :: pid()
  def cancellation_token do
    spawn(fn ->
      receive do
        :cancel -> :ok
      end
    end)
  end

  @doc "Cancels every in-flight and subsequent call scoped to `token`."
  @spec cancel(pid()) :: :ok
  def cancel(token) when is_pid(token) do
    send(token, :cancel)
    :ok
  end

  defp effective_timeout(client, options) do
    requested = Keyword.get(options, :timeout, client.timeout)

    case client.deadline do
      nil -> requested
      deadline -> min(requested, max(deadline - System.monotonic_time(:millisecond), 0))
    end
  end

  defp retry_config(client, operation, request) do
    config = client.retry || Temporal.Common.Retry.config(nil)

    if mutating?(operation) and not idempotent?(request) do
      Temporal.Common.Retry.config(false)
    else
      config
    end
  end

  @doc false
  def mutating?(operation) do
    name = to_string(operation)

    String.starts_with?(name, "create_") or String.starts_with?(name, "delete_") or
      String.starts_with?(name, "update_") or String.starts_with?(name, "set_") or
      String.starts_with?(name, "add_") or String.starts_with?(name, "rename_")
  end

  @doc false
  def idempotent?(request) do
    case Map.get(request, :async_operation_id) do
      nil -> false
      "" -> false
      _id -> true
    end
  end

  def close(client) do
    if function_exported?(GRPC.Stub, :disconnect, 1),
      do: GRPC.Stub.disconnect(client.channel),
      else: :ok
  end

  defp authorize(metadata, api_key) do
    cond do
      Map.has_key?(metadata, "authorization") ->
        metadata

      is_function(api_key, 0) ->
        authorize(metadata, api_key.())

      api_key in [nil, ""] ->
        metadata

      match?("Bearer " <> _, api_key) ->
        Map.put(metadata, "authorization", api_key)

      true ->
        Map.put(metadata, "authorization", "Bearer " <> api_key)
    end
  end
end
