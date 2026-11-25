defmodule Temporal.Client.Connection do
  @moduledoc """
  A shareable gRPC connection and SDK conversion configuration.

  ## Transport options

    * `:tls` — `false` to disable, `true` for verified TLS against the system CA bundle, or a
      keyword list. The list accepts the SDK-friendly names `:client_cert`/`:client_key` (PEM
      binaries) and `:client_cert_file`/`:client_key_file` for mTLS, `:server_root_ca_cert` or
      `:server_root_ca_cert_file` to pin a CA, and `:server_name_override` for SNI, alongside any
      raw `:ssl` option. TLS defaults on for `https://` targets and for Temporal Cloud hostnames.
    * `:keepalive` — milliseconds between HTTP/2 keepalive pings. **On by default** (30 seconds),
      matching the TypeScript SDK and this SDK's own Cloud client: a Temporal long poll sits idle
      for up to seventy seconds, which NATs and load balancers routinely mistake for a dead
      connection. Pass `keepalive: false` to turn it off.
    * `:keepalive_tolerance` — how many unacknowledged pings to tolerate before the connection is
      considered dead. This is the knob `gun` actually has; see below.
    * `:proxy` — `"host:port"` or `{host, port}` to reach the server through an HTTP CONNECT proxy.
  There is deliberately no message-size option. The `grpc` library this SDK uses exposes no
  client-side message-length setting — not at connect, not per call — so an option here could only
  be a no-op. It previously existed, was documented, and raised `unknown keys` from
  `GRPC.Stub.connect`, meaning anyone who set it could not connect at all.

  There is, for the same reason, no `:keepalive_timeout`. It existed and was documented, and it was
  forwarded straight into `gun`'s `http2_opts`, which validates that map and answers
  `{:error, {:options, {:http2, {:keepalive_timeout, _}}}}` — so setting it did not merely fail to
  bound the ping, it made the connection impossible. `gun` measures liveness in unacknowledged
  pings rather than in milliseconds, so `:keepalive_tolerance` is the option that does the job.

  ## Credential rotation

  `:api_key` accepts a zero-arity function as well as a string. The function is called for every
  request, so a rotating key can be swapped without rebuilding the connection or restarting
  Workers holding it.

  A caller that supplies its own `authorization` metadata — at `connect/1`, in a `with_metadata/3`
  scope, or on a single call — keeps it; the configured key only fills the header in when nothing
  more specific has.

  ## External storage

  `:external_storage` takes a `Temporal.Common.ExternalStorage` (or the options to build one).
  Payloads at or above its size threshold are then stored through a driver and replaced by a
  reference, after the payload codecs have run. Workers started on the connection use it too.

  ## Capability probe

  `connect/1` calls `GetSystemInfo` once and records the server's version and capabilities on the
  connection, the same handshake the TypeScript SDK performs. The probe never fails a connect: an
  older server, or one that refuses the call, simply leaves `:capabilities` unset. `lazy/1` skips
  it, for a connection built somewhere that must not make a round trip.

  ## Scoped call context

  `with_deadline/3` and `with_metadata/3` apply a ceiling or extra headers to every call made with
  the connection they yield, including the polling inside `Temporal.Client.WorkflowHandle.result/2`.
  A scoped deadline is a ceiling, not an override: a shorter per-call timeout still wins.
  """

  alias Temporal.Common.{DataConverter, ExternalStorage, PayloadCodec}
  alias Temporal.Api.Common.V1.{Payload, Payloads}
  alias Temporal.Api.Workflowservice.V1, as: WS

  @client_name "temporal-elixir"
  @client_version Mix.Project.config()[:version] || "0.0.0"

  @default_keepalive 30_000

  @enforce_keys [:channel, :target, :namespace, :identity]
  defstruct [
    :channel,
    :target,
    :namespace,
    :identity,
    :api_key,
    :serialization_context,
    :deadline,
    :server_version,
    :capabilities,
    retry: nil,
    data_converter: Temporal.Common.DataConverter.ErlangTerm,
    payload_codecs: [],
    external_storage: nil,
    encode_common_attributes: false,
    interceptors: [],
    metadata: %{},
    rpc_timeout: 15_000,
    long_poll_timeout: 70_000
  ]

  @type t :: %__MODULE__{}

  @doc """
  Connects, then probes the server once with `GetSystemInfo`.

  Pass `lazy: true` — or call `lazy/1` — to skip the probe.
  """
  @spec connect(keyword()) :: {:ok, t()} | {:error, term()}
  def connect(options \\ []) do
    with {:ok, options} <- Temporal.Client.Plugin.apply(options),
         {:ok, connection} <- do_connect(options) do
      if Keyword.get(options, :lazy, false),
        do: {:ok, connection},
        else: {:ok, probe_capabilities(connection)}
    end
  end

  @doc """
  Connects without the `GetSystemInfo` capability probe.

  The counterpart of TypeScript's `Connection.lazy`: build the connection now, ask the server
  nothing. `:capabilities` and `:server_version` stay `nil` until `system_info/2` is called.
  """
  @spec lazy(keyword()) :: {:ok, t()} | {:error, term()}
  def lazy(options \\ []), do: connect(Keyword.put(options, :lazy, true))

  @doc """
  Reads the server's version and capabilities.

  Returns the raw `GetSystemInfoResponse`. `connect/1` calls this once and stores the result on the
  connection; call it again to refresh after a server upgrade.
  """
  @spec system_info(t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def system_info(%__MODULE__{} = connection, options \\ []) do
    Temporal.Client.Service.rpc(
      connection,
      :workflow,
      :get_system_info,
      %WS.GetSystemInfoRequest{},
      options
    )
  end

  defp probe_capabilities(connection) do
    case system_info(connection) do
      {:ok, %WS.GetSystemInfoResponse{} = response} ->
        %{
          connection
          | server_version: response.server_version,
            capabilities: response.capabilities
        }

      _other ->
        connection
    end
  rescue
    _error -> connection
  catch
    _kind, _reason -> connection
  end

  defp do_connect(options) do
    validate_options!(options)

    target = normalize_target(Keyword.get(options, :target, "localhost:7233"))
    namespace = Keyword.get(options, :namespace, "default")

    identity =
      Keyword.get_lazy(options, :identity, fn ->
        "#{System.pid()}@#{node()}-temporal-elixir"
      end)

    with {:ok, channel} <- GRPC.Stub.connect(target, connect_options(target, options)) do
      {:ok,
       %__MODULE__{
         channel: channel,
         target: target,
         namespace: namespace,
         identity: identity,
         api_key: Keyword.get(options, :api_key),
         retry: Temporal.Common.Retry.config(Keyword.get(options, :retry)),
         data_converter:
           options
           |> Keyword.get(:data_converter, Temporal.Common.DataConverter.default())
           |> Temporal.Common.DataConverter.resolve(),
         payload_codecs: Keyword.get(options, :payload_codecs, []),
         external_storage: external_storage(Keyword.get(options, :external_storage)),
         encode_common_attributes: Keyword.get(options, :encode_common_attributes, false),
         interceptors: Keyword.get(options, :interceptors, []),
         metadata: Map.new(Keyword.get(options, :metadata, %{})),
         rpc_timeout: Keyword.get(options, :rpc_timeout, 15_000),
         long_poll_timeout: Keyword.get(options, :long_poll_timeout, 70_000)
       }}
    end
  end

  @doc """
  Closes the connection. Safe to call more than once.

  `GRPC.Stub.disconnect/1` calls into an orchestrator that stops itself after replying, so a
  second close exits the caller with `:noproc` (or `:normal`, racing the shutdown) instead of
  returning an error.
  """
  @spec close(t()) :: :ok
  def close(%__MODULE__{channel: nil}), do: :ok

  def close(%__MODULE__{channel: channel}) do
    _ = GRPC.Stub.disconnect(channel)
    :ok
  catch
    :exit, _reason -> :ok
  end

  @spec call_options(t(), keyword()) :: keyword()
  def call_options(connection, options \\ []) do
    namespace = Keyword.get(options, :namespace, connection.namespace)

    metadata =
      connection.metadata
      |> Map.put_new("temporal-namespace", namespace)
      |> Map.put_new("client-name", @client_name)
      |> Map.put_new("client-version", @client_version)
      |> maybe_authorize(connection.api_key)
      |> Map.merge(Map.new(Keyword.get(options, :metadata, %{})))

    [
      metadata: metadata,
      timeout: effective_timeout(connection, options)
    ]
  end

  @doc "The client name and version this SDK reports on every request."
  @spec client_identity() :: {String.t(), String.t()}
  def client_identity, do: {@client_name, @client_version}

  @doc """
  Runs `fun` with a deadline applied to every call made with the connection it is given.

  `duration` is anything `Temporal.Common.Duration` accepts. The deadline is a ceiling rather than
  an override — a shorter per-call `:timeout` still wins — because a scope whose guarantee a single
  call could lengthen would guarantee nothing. Nesting narrows: an inner scope can only shorten the
  outer one.
  """
  @spec with_deadline(t(), term(), (t() -> result)) :: result when result: term()
  def with_deadline(%__MODULE__{} = connection, duration, fun) when is_function(fun, 1) do
    deadline =
      System.monotonic_time(:millisecond) + Temporal.Common.Duration.to_milliseconds(duration)

    deadline =
      case connection.deadline do
        nil -> deadline
        existing -> min(existing, deadline)
      end

    fun.(%{connection | deadline: deadline})
  end

  @doc """
  Runs `fun` with extra gRPC metadata on every call made with the connection it is given.

  Layered over the connection's own metadata, so a scope can add an `authorization` header for one
  block of work without rebuilding the connection. A per-call `:metadata` option still wins.
  """
  @spec with_metadata(t(), map() | keyword(), (t() -> result)) :: result when result: term()
  def with_metadata(%__MODULE__{} = connection, metadata, fun) when is_function(fun, 1) do
    fun.(%{connection | metadata: Map.merge(connection.metadata, Map.new(metadata))})
  end

  defp effective_timeout(connection, options) do
    requested = Keyword.get(options, :timeout, connection.rpc_timeout)

    case connection.deadline do
      nil ->
        requested

      deadline ->
        remaining = max(deadline - System.monotonic_time(:millisecond), 0)
        if requested == :infinity, do: remaining, else: min(requested, remaining)
    end
  end

  @spec encode(t(), [term()]) :: Payloads.t()
  def encode(%__MODULE__{} = connection, values) do
    payloads = DataConverter.encode(connection.data_converter, values).payloads

    {:ok, payloads} =
      PayloadCodec.encode(connection.payload_codecs, payloads, serialization_context(connection))

    payloads =
      ExternalStorage.store(
        connection.external_storage,
        payloads,
        serialization_context(connection)
      )

    %Payloads{payloads: payloads}
  end

  @spec encode_one(t(), term()) :: Payload.t()
  def encode_one(connection, value) do
    %Payloads{payloads: [payload]} = encode(connection, [value])
    payload
  end

  @spec decode(t(), nil | Payloads.t()) :: [term()]
  def decode(_connection, nil), do: []

  def decode(%__MODULE__{} = connection, %Payloads{payloads: payloads}) do
    payloads = ExternalStorage.retrieve(connection.external_storage, payloads)

    {:ok, payloads} =
      PayloadCodec.decode(connection.payload_codecs, payloads, serialization_context(connection))

    DataConverter.decode(connection.data_converter, %Payloads{payloads: payloads})
  end

  @spec decode_one(t(), Payload.t()) :: term()
  def decode_one(connection, payload) do
    [value] = decode(connection, %Payloads{payloads: [payload]})
    value
  end

  defp external_storage(nil), do: nil
  defp external_storage(%ExternalStorage{} = storage), do: storage
  defp external_storage(options) when is_list(options), do: ExternalStorage.new(options)

  defp external_storage(other) do
    raise ArgumentError,
          ":external_storage must be a Temporal.Common.ExternalStorage or its options, got: " <>
            inspect(other)
  end

  defp normalize_target(target) do
    cond do
      String.starts_with?(target, ["http://", "https://"]) -> target
      String.contains?(target, [".tmprl.cloud", ".api.temporal.io"]) -> "https://" <> target
      true -> target
    end
  end

  @doc """
  The transport options `connect/1` derives for `target`.

  Exposed so the derived TLS, keepalive, and proxy settings can be inspected — and asserted —
  without opening a socket.
  """
  @spec connect_options(String.t(), keyword()) :: keyword()
  def connect_options(target, options) do
    target = normalize_target(target)

    adapter_opts =
      options
      |> Keyword.get(:adapter_opts, [])
      |> put_keepalive(options)
      |> put_proxy(options)

    base = [adapter_opts: adapter_opts]

    case credentials(target, options) do
      nil -> base
      credentials -> [{:cred, credentials} | base]
    end
  end

  defp put_keepalive(adapter_opts, options) do
    case Keyword.get(options, :keepalive, @default_keepalive) do
      interval when interval in [nil, false] ->
        adapter_opts

      interval ->
        http2_opts =
          adapter_opts
          |> Keyword.get(:http2_opts, %{})
          |> Map.put(:keepalive, interval)

        http2_opts =
          case Keyword.get(options, :keepalive_tolerance) do
            nil -> http2_opts
            tolerance -> Map.put(http2_opts, :keepalive_tolerance, tolerance)
          end

        Keyword.put(adapter_opts, :http2_opts, http2_opts)
    end
  end

  defp put_proxy(adapter_opts, options) do
    case Keyword.get(options, :proxy) do
      nil -> adapter_opts
      {host, port} -> Keyword.put(adapter_opts, :proxy, {to_charlist(host), port})
      proxy when is_binary(proxy) -> Keyword.put(adapter_opts, :proxy, parse_proxy(proxy))
    end
  end

  defp parse_proxy(proxy) do
    case String.split(proxy, ":") do
      [host, port] -> {to_charlist(host), String.to_integer(port)}
      [host] -> {to_charlist(host), 80}
    end
  end

  defp credentials(target, options) do
    tls = Keyword.get(options, :tls, String.starts_with?(target, "https://"))

    case tls do
      false -> nil
      true -> GRPC.Credential.new(ssl: [verify: :verify_peer, cacertfile: CAStore.file_path()])
      tls_options when is_list(tls_options) -> GRPC.Credential.new(ssl: ssl_options(tls_options))
    end
  end

  defp ssl_options(tls_options) do
    {known, raw} =
      Keyword.split(tls_options, [
        :client_cert,
        :client_key,
        :client_cert_file,
        :client_key_file,
        :server_root_ca_cert,
        :server_root_ca_cert_file,
        :server_name_override
      ])

    raw
    |> Keyword.put_new(:verify, :verify_peer)
    |> put_client_identity(known)
    |> put_server_trust(known)
    |> put_server_name(known)
  end

  defp put_client_identity(ssl, known) do
    ssl
    |> maybe_keyword(:cert, pem_entry(Keyword.get(known, :client_cert), :certificate))
    |> maybe_keyword(:certfile, Keyword.get(known, :client_cert_file))
    |> maybe_keyword(:key, pem_entry(Keyword.get(known, :client_key), :key))
    |> maybe_keyword(:keyfile, Keyword.get(known, :client_key_file))
  end

  defp put_server_trust(ssl, known) do
    case {Keyword.get(known, :server_root_ca_cert), Keyword.get(known, :server_root_ca_cert_file)} do
      {nil, nil} ->
        Keyword.put_new_lazy(ssl, :cacertfile, &CAStore.file_path/0)

      {nil, file} ->
        Keyword.put(ssl, :cacertfile, file)

      {pem, _file} ->
        Keyword.put(ssl, :cacerts, [pem_entry(pem, :certificate)])
    end
  end

  defp put_server_name(ssl, known) do
    case Keyword.get(known, :server_name_override) do
      nil -> ssl
      name -> Keyword.put(ssl, :server_name_indication, to_charlist(name))
    end
  end

  defp pem_entry(nil, _kind), do: nil

  defp pem_entry(pem, kind) when is_binary(pem) do
    case :public_key.pem_decode(pem) do
      [] ->
        raise ArgumentError, "expected a PEM-encoded #{kind}, got #{byte_size(pem)} bytes"

      entries ->
        {type, der, _cipher} = List.first(entries)
        if kind == :key, do: {type, der}, else: der
    end
  end

  defp maybe_keyword(keyword, _key, nil), do: keyword
  defp maybe_keyword(keyword, key, value), do: Keyword.put(keyword, key, value)

  defp validate_options!(options) do
    case Keyword.get(options, :api_key) do
      key when is_nil(key) or is_binary(key) ->
        :ok

      key when is_function(key, 0) ->
        :ok

      key ->
        raise ArgumentError,
              ":api_key must be a string or a zero-arity function, got: #{inspect(key)}"
    end
  end

  defp maybe_authorize(metadata, key) do
    cond do
      Map.has_key?(metadata, "authorization") ->
        metadata

      is_function(key, 0) ->
        maybe_authorize(metadata, key.())

      key in [nil, ""] ->
        metadata

      match?("Bearer " <> _, key) ->
        Map.put(metadata, "authorization", key)

      true ->
        Map.put(metadata, "authorization", "Bearer " <> key)
    end
  end

  @doc """
  Returns a connection whose payload codecs receive `fields` in their serialization context.

  `fields` are layered over whatever context the connection already carries, and a `nil` value
  never clears an existing field. Scoping is cumulative because it is applied in layers: a client
  scopes to a Workflow, then a handle scopes to a run. Replacing the context outright would make
  the narrower scope silently discard what the wider one established.

  The connection's Namespace is always included and cannot be overridden — a codec's key selection
  must not be steerable by a caller-supplied value.
  """
  @spec with_serialization_context(t(), keyword() | map()) :: t()
  def with_serialization_context(%__MODULE__{} = connection, fields) do
    base = connection.serialization_context || Temporal.Common.SerializationContext.empty()

    %{
      connection
      | serialization_context: Temporal.Common.SerializationContext.merge(base, fields)
    }
  end

  @doc """
  The connection to read or write an outcome with, given what the server propagated.

  Returns `connection` unchanged when `propagated` is `nil`. Otherwise the outcome belongs to a
  Nexus operation and is converted under that operation's identity; see
  `Temporal.Common.SerializationContext.from_propagated_nexus/2`.
  """
  @spec for_nexus_outcome(t(), nil | map()) :: t()
  def for_nexus_outcome(%__MODULE__{} = connection, propagated) do
    case Temporal.Common.SerializationContext.from_propagated_nexus(
           connection.namespace,
           propagated
         ) do
      nil -> connection
      context -> %{connection | serialization_context: context}
    end
  end

  @doc """
  The connection a per-call `:namespace` override addresses.

  A per-call `:namespace` redirects the RPC, but `encode/2` and `decode/2` pin the *connection's*
  Namespace into the serialization context. Left alone, a call that overrode the Namespace encoded
  its payloads under a Namespace they were never stored in, and a codec that selects a key per
  Namespace picked the wrong one — silently, because the round trip inside one process still
  matched.

  The override is honoured rather than rejected: `:namespace` already means "perform this operation
  in that Namespace", and payload conversion is part of the operation. Callers who must not have
  the codec context move should build a separate connection instead of overriding per call.
  """
  @spec for_namespace(t(), keyword()) :: t()
  def for_namespace(%__MODULE__{} = connection, options) do
    case Keyword.get(options, :namespace) do
      nil -> connection
      namespace when namespace == connection.namespace -> connection
      namespace -> %{connection | namespace: namespace}
    end
  end

  defp serialization_context(%__MODULE__{serialization_context: nil} = connection) do
    Temporal.Common.SerializationContext.new(namespace: connection.namespace)
  end

  defp serialization_context(%__MODULE__{serialization_context: context} = connection) do
    %{context | namespace: connection.namespace}
  end
end
