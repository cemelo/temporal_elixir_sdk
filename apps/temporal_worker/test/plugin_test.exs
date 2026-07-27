defmodule Temporal.Worker.PluginTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.Plugin

  defmodule OptionsPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def worker_options(state, options), do: Keyword.merge(options, state)
  end

  defmodule InterceptorPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def interceptors(state), do: [{state[:module], nil}]
  end

  defmodule HookPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def on_start(state, worker), do: send(state[:owner], {:on_start, worker})

    @impl true
    def on_shutdown(state, worker), do: send(state[:owner], {:on_shutdown, worker})
  end

  defmodule FailingPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(_config), do: {:error, :nope}
  end

  test "worker options reach the option list" do
    assert {:ok, options} = Plugin.apply(plugins: [{OptionsPlugin, [task_queue: "from-plugin"]}])
    assert options[:task_queue] == "from-plugin"
  end

  test "interceptors are contributed ahead of directly-passed ones" do
    assert {:ok, options} =
             Plugin.apply(
               interceptors: [Direct],
               plugins: [{InterceptorPlugin, [module: FromPlugin]}]
             )

    assert options[:interceptors] == [{FromPlugin, nil}, Direct]
  end

  test "a failing plugin names itself" do
    assert {:error, {:plugin_failed, FailingPlugin, :nope}} =
             Plugin.apply(plugins: [FailingPlugin])
  end

  test "on_start and on_shutdown fire once each" do
    assert {:ok, options} = Plugin.apply(plugins: [{HookPlugin, [owner: self()]}])

    worker = self()
    :ok = Plugin.notify(options, :on_start, worker)
    :ok = Plugin.notify(options, :on_shutdown, worker)

    assert_received {:on_start, ^worker}
    assert_received {:on_shutdown, ^worker}
    refute_received {:on_start, _}
  end

  test "plugins without hooks are skipped rather than crashing notify" do
    assert {:ok, options} = Plugin.apply(plugins: [{OptionsPlugin, []}])
    assert :ok = Plugin.notify(options, :on_start, self())
  end

  test "the :plugins key is consumed" do
    assert {:ok, options} = Plugin.apply(plugins: [{OptionsPlugin, []}], task_queue: "tq")
    refute Keyword.has_key?(options, :plugins)
  end

  test "shares the Client.Plugin shape, so one mental model covers both" do
    client_callbacks = Temporal.Client.Plugin.behaviour_info(:callbacks) |> Enum.sort()
    worker_callbacks = Plugin.behaviour_info(:callbacks) |> Enum.sort()

    assert {:init, 1} in client_callbacks
    assert {:init, 1} in worker_callbacks
    assert {:interceptors, 1} in client_callbacks
    assert {:interceptors, 1} in worker_callbacks
  end
end
