defmodule Temporal.Worker.Plugin do
  @moduledoc """
  Packages Worker options and interceptors as one installable unit.

  The Worker-side counterpart to `Temporal.Client.Plugin`, and deliberately the same shape: a
  plugin contributes configuration and interceptors, plus start and shutdown hooks for things that
  need to live exactly as long as the Worker does — a metrics reporter, a lease, a warm cache.

      Temporal.Worker.start_link(
        task_queue: "tq",
        plugins: [{MyApp.MetricsPlugin, prefix: "workers"}]
      )
  """

  @doc "Prepares plugin state. Returning `{:error, reason}` fails Worker start."
  @callback init(config :: term()) :: {:ok, state :: term()} | {:error, term()}

  @doc "Returns the Worker options to use, given the ones assembled so far."
  @callback worker_options(state :: term(), options :: keyword()) :: keyword()

  @doc "Interceptors this plugin contributes, scoped to this Worker."
  @callback interceptors(state :: term()) :: [module() | {module(), term()}]

  @doc """
  Called once the Worker's supervision tree is up, before `Temporal.Worker.start_link/1` returns.

  Raising here fails the start: the tree is torn down and the exception reaches the caller, because
  a Worker already polling for tasks with half its hooks installed is worse than one that never
  started.
  """
  @callback on_start(state :: term(), worker :: pid()) :: :ok

  @doc """
  Called as the Worker begins shutting down, before any child is stopped, so the Worker is still
  live enough to release a lease or flush against.

  The counterpart of an `on_start` that returned: it is not called when `on_start` raised, nor for a
  Worker that has already terminated.
  """
  @callback on_shutdown(state :: term(), worker :: pid()) :: :ok

  @doc """
  The plugin's version, reported next to its name in Worker heartbeats.
  """
  @callback version() :: String.t()

  @optional_callbacks worker_options: 2, interceptors: 1, on_start: 2, on_shutdown: 2, version: 0

  @doc false
  @spec apply(keyword()) :: {:ok, keyword()} | {:error, term()}
  def apply(options) do
    {plugins, options} = Keyword.pop(options, :plugins, [])

    Enum.reduce_while(plugins, {:ok, options}, fn plugin, {:ok, current} ->
      case install(plugin, current) do
        {:ok, next} -> {:cont, {:ok, next}}
        {:error, reason} -> {:halt, {:error, {:plugin_failed, module(plugin), reason}}}
      end
    end)
  end

  @doc false
  @spec notify(keyword(), :on_start | :on_shutdown, pid()) :: :ok
  def notify(options, hook, worker) do
    for {module, state} <- Keyword.get(options, :__plugin_states__, []),
        function_exported?(module, hook, 2) do
      Kernel.apply(module, hook, [state, worker])
    end

    :ok
  end

  defp install(plugin, options) do
    module = module(plugin)

    with {:ok, state} <- module.init(config(plugin)) do
      options =
        options
        |> maybe_worker_options(module, state)
        |> Keyword.update(
          :interceptors,
          contributed(module, state),
          &(contributed(module, state) ++ &1)
        )
        |> Keyword.update(:__plugin_states__, [{module, state}], &(&1 ++ [{module, state}]))

      {:ok, options}
    end
  end

  defp maybe_worker_options(options, module, state) do
    if function_exported?(module, :worker_options, 2),
      do: module.worker_options(state, options),
      else: options
  end

  defp contributed(module, state) do
    if function_exported?(module, :interceptors, 1), do: module.interceptors(state), else: []
  end

  defp module({module, _config}), do: module
  defp module(module), do: module

  defp config({_module, config}), do: config
  defp config(_module), do: nil
end
