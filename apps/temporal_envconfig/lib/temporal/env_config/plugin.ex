defmodule Temporal.EnvConfig.Plugin do
  @moduledoc """
  Installs a `temporal.toml` profile as connection options.

      Temporal.Client.connect(plugins: [{Temporal.EnvConfig.Plugin, profile: "prod"}])

  The plugin exists so that the file never has to be threaded through application code. A release
  that connects in three places would otherwise call `Temporal.EnvConfig.connect_options/1` three
  times and merge the result by hand each time, and the merge is the part that is easy to get
  wrong.

  ## Precedence

  Options passed directly to `Temporal.Client.connect/1` win over the profile. This has no
  TypeScript analogue — there the loader is called explicitly and the caller does the merging — but
  it is the only ordering that makes the plugin usable: the profile is the deployment's baseline
  and the call site is the specific thing being connected, so

      Temporal.Client.connect(
        namespace: "billing",
        plugins: [{Temporal.EnvConfig.Plugin, []}]
      )

  connects to `billing` whatever the profile says, while still taking the profile's address, TLS
  material and API key.

  `:metadata` is the one exception to wholesale replacement: the profile's `grpc_meta` and the call
  site's `:metadata` are merged per header, with the call site winning on a collision. Headers are
  additive by nature — a profile carrying a tenant header and a call site adding a trace header
  both expect their header to survive.

  ## Configuration

  The plugin's config is passed straight to `Temporal.EnvConfig.connect_options/1`, so `:profile`,
  `:source`, `:disable_file`, `:disable_env`, `:strict` and `:env` all work here. A configuration
  failure fails the connection with `{:error, {:plugin_failed, #{inspect(__MODULE__)}, reason}}`
  rather than connecting to something unintended.
  """

  @behaviour Temporal.Client.Plugin

  @impl true
  def init(config), do: Temporal.EnvConfig.connect_options(config || [])

  @impl true
  def connect_options(profile_options, options) do
    metadata = Map.merge(metadata(profile_options), metadata(options))
    merged = Keyword.merge(profile_options, options)

    if metadata == %{},
      do: Keyword.delete(merged, :metadata),
      else: Keyword.put(merged, :metadata, metadata)
  end

  defp metadata(options) do
    case Keyword.get(options, :metadata) do
      nil -> %{}
      map when is_map(map) -> map
      list when is_list(list) -> Map.new(list)
    end
  end
end
