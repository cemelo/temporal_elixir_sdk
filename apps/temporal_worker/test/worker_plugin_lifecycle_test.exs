defmodule Temporal.Worker.PluginLifecycleTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Worker.SlotSupplier

  defmodule HookPlugin do
    @moduledoc false
    @behaviour Temporal.Worker.Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def on_start(state, worker), do: send(state[:owner], {:on_start, worker})

    @impl true
    def on_shutdown(state, worker), do: send(state[:owner], {:on_shutdown, worker})
  end

  defmodule CountingPlugin do
    @moduledoc false
    @behaviour Temporal.Worker.Plugin

    @impl true
    def init(config) do
      send(config[:owner], :plugin_initialised)
      {:ok, config}
    end

    @impl true
    def worker_options(state, options), do: Keyword.merge(options, state[:worker_options])
  end

  defmodule RaisingStartPlugin do
    @moduledoc false
    @behaviour Temporal.Worker.Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def on_start(state, worker) do
      send(state[:owner], {:on_start_attempted, worker})
      raise "lease unavailable"
    end
  end

  defmodule FailingPlugin do
    @moduledoc false
    @behaviour Temporal.Worker.Plugin

    @impl true
    def init(_config), do: {:error, :nope}
  end

  test "on_start fires from start_link, with the Worker pid it returns" do
    {:ok, worker} = start_worker(plugins: [{HookPlugin, owner: self()}])

    assert_received {:on_start, ^worker}
    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
  end

  test "on_shutdown fires from shutdown, before anything is torn down, and only once" do
    {:ok, worker} = start_worker(plugins: [{HookPlugin, owner: self()}])
    assert_received {:on_start, ^worker}

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
    assert_received {:on_shutdown, ^worker}

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
    refute_received {:on_shutdown, _worker}
  end

  test "a plugin raising in on_start leaves no half-started Worker behind" do
    assert_raise RuntimeError, "lease unavailable", fn ->
      start_worker(plugins: [{RaisingStartPlugin, owner: self()}])
    end

    assert_received {:on_start_attempted, worker}
    refute Process.alive?(worker)
  end

  test "a plugin is installed once, not once per supervision layer" do
    {:ok, worker} =
      start_worker(plugins: [{CountingPlugin, owner: self(), worker_options: []}])

    assert_received :plugin_initialised
    refute_received :plugin_initialised

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
  end

  test "options contributed by a plugin still reach the supervision tree" do
    id = worker_id()

    {:ok, worker} =
      start_worker(
        id: id,
        plugins: [
          {CountingPlugin, owner: self(), worker_options: [max_concurrent_activities: 7]}
        ]
      )

    assert %{limit: 7} =
             SlotSupplier.status(
               {:via, Registry, {Temporal.Worker.Registry, {id, :activity_slots}}}
             )

    assert :ok = Temporal.Worker.shutdown(worker, 1_000)
  end

  test "a plugin that fails to initialise fails the start and names itself" do
    assert_raise ArgumentError, ~r/Worker plugin failed.*FailingPlugin/, fn ->
      start_worker(plugins: [FailingPlugin])
    end
  end

  defp start_worker(options) do
    Temporal.Worker.start_link(
      Keyword.merge(
        [
          id: worker_id(),
          connection: connection(),
          task_queue: "plugin-lifecycle-queue",
          workflow_pollers: 0,
          activity_pollers: 0,
          nexus_pollers: 0,
          sticky_execution: false
        ],
        options
      )
    )
  end

  defp connection do
    %Connection{channel: nil, target: "test", namespace: "default", identity: "worker"}
  end

  defp worker_id, do: "plugin-lifecycle-#{System.unique_integer([:positive])}"
end
