defmodule Temporal.Client.Plugin do
  @moduledoc """
  Packages connection options and interceptors as one installable unit.

  Connecting to Temporal Cloud is not one setting, it is a checklist: an endpoint, TLS material or
  an API key, a refresh strategy, and the interceptor that applies it to every call. A plugin
  bundles that checklist so it is installed rather than reassembled at each call site.

      Temporal.Client.Connection.connect(
        target: "my-ns.acct.tmprl.cloud:7233",
        plugins: [{Temporal.Client.Plugin.ApiKey, key: fn -> read_key() end}]
      )

  A plugin contributes options and interceptors; it is not a fourth interception layer. The
  interception contract already exists and is well-shaped, so this is packaging rather than new
  machinery — deliberately thin.

  ## Callbacks

  `c:init/1` runs once at connect and returns the plugin's state, or `{:error, reason}` to fail the
  connection. `c:connect_options/2` may add or override connect options. `c:interceptors/1`
  contributes interceptors, installed ahead of any passed directly to `connect/1`.
  """

  @doc "Prepares plugin state. Returning `{:error, reason}` fails the connection."
  @callback init(config :: term()) :: {:ok, state :: term()} | {:error, term()}

  @doc "Returns the connect options to use, given the ones assembled so far."
  @callback connect_options(state :: term(), options :: keyword()) :: keyword()

  @doc "Interceptors this plugin contributes."
  @callback interceptors(state :: term()) :: [module() | {module(), term()}]

  @optional_callbacks connect_options: 2, interceptors: 1

  @doc false
  @spec apply(keyword()) :: {:ok, keyword()} | {:error, term()}
  def apply(options) do
    {plugins, options} = Keyword.pop(options, :plugins, [])

    Enum.reduce_while(plugins, {:ok, options}, fn plugin, {:ok, current} ->
      {module, config} =
        case plugin do
          {module, config} -> {module, config}
          module -> {module, nil}
        end

      case install(module, config, current) do
        {:ok, next} -> {:cont, {:ok, next}}
        {:error, reason} -> {:halt, {:error, {:plugin_failed, module, reason}}}
      end
    end)
  end

  defp install(module, config, options) do
    with {:ok, state} <- module.init(config) do
      options =
        if function_exported?(module, :connect_options, 2),
          do: module.connect_options(state, options),
          else: options

      interceptors =
        if function_exported?(module, :interceptors, 1), do: module.interceptors(state), else: []

      {:ok,
       Keyword.update(
         options,
         :interceptors,
         interceptors,
         &(interceptors ++ &1)
       )}
    end
  end
end
