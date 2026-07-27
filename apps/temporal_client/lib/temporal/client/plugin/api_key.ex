defmodule Temporal.Client.Plugin.ApiKey do
  @moduledoc """
  API-key authentication with refresh, the case the plugin system exists for.

  Temporal Cloud API keys expire. `Temporal.Client.Connection` already accepts a zero-arity
  function for `:api_key` and calls it per request, so rotation works — but a key that expires
  mid-flight still produces one `UNAUTHENTICATED` failure that the caller has to interpret. This
  plugin closes that gap: it installs an interceptor that, on `UNAUTHENTICATED`, refreshes once and
  retries the call.

      Temporal.Client.Connection.connect(
        target: "my-ns.acct.tmprl.cloud:7233",
        plugins: [{Temporal.Client.Plugin.ApiKey, key: &MyApp.Keys.current/0}]
      )

  `:key` accepts a string or a zero-arity function. `:refresh` is an optional zero-arity function
  called before the single retry; without it the retry simply re-reads `:key`.
  """

  @behaviour Temporal.Client.Plugin

  @unauthenticated 16

  defmodule Interceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @unauthenticated 16

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, next, %{refresh: refresh}) do
      case next.(input) do
        {:error, %GRPC.RPCError{status: @unauthenticated}} = error ->
          if refresh, do: refresh.()
          if refresh, do: next.(input), else: error

        result ->
          result
      end
    end
  end

  @impl true
  def init(config) do
    case Keyword.fetch(config || [], :key) do
      {:ok, key} when is_binary(key) or is_function(key, 0) ->
        {:ok, %{key: key, refresh: Keyword.get(config, :refresh)}}

      {:ok, other} ->
        {:error, {:invalid_api_key, other}}

      :error ->
        {:error, :missing_api_key}
    end
  end

  @impl true
  def connect_options(state, options), do: Keyword.put(options, :api_key, state.key)

  @impl true
  def interceptors(state), do: [{Interceptor, %{refresh: state.refresh}}]

  @doc false
  def unauthenticated_status, do: @unauthenticated
end
