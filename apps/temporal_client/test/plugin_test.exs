defmodule Temporal.Client.PluginTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Plugin

  defmodule OptionsPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def connect_options(state, options), do: Keyword.merge(options, state)
  end

  defmodule InterceptorPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(config), do: {:ok, config}

    @impl true
    def interceptors(state), do: [{state[:module], state[:config]}]
  end

  defmodule FailingPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(_config), do: {:error, :nope}
  end

  defmodule MinimalPlugin do
    @moduledoc false
    @behaviour Plugin

    @impl true
    def init(_config), do: {:ok, :state}
  end

  describe "apply/1" do
    test "a plugin's connect options reach the option list" do
      assert {:ok, options} =
               Plugin.apply(plugins: [{OptionsPlugin, [namespace: "from-plugin"]}])

      assert options[:namespace] == "from-plugin"
    end

    test "a plugin's interceptors are installed" do
      assert {:ok, options} =
               Plugin.apply(plugins: [{InterceptorPlugin, [module: SomeInterceptor, config: 1]}])

      assert options[:interceptors] == [{SomeInterceptor, 1}]
    end

    test "plugin interceptors come before ones passed directly" do
      assert {:ok, options} =
               Plugin.apply(
                 interceptors: [Direct],
                 plugins: [{InterceptorPlugin, [module: FromPlugin, config: nil]}]
               )

      assert options[:interceptors] == [{FromPlugin, nil}, Direct]
    end

    test "multiple plugins compose in declaration order" do
      assert {:ok, options} =
               Plugin.apply(
                 plugins: [
                   {InterceptorPlugin, [module: First, config: nil]},
                   {InterceptorPlugin, [module: Second, config: nil]}
                 ]
               )

      assert options[:interceptors] == [{Second, nil}, {First, nil}]
    end

    test "optional callbacks may be omitted" do
      assert {:ok, options} = Plugin.apply(plugins: [MinimalPlugin])
      assert options[:interceptors] == []
    end

    test "a failing plugin fails the whole thing, naming which one" do
      assert {:error, {:plugin_failed, FailingPlugin, :nope}} =
               Plugin.apply(plugins: [FailingPlugin])
    end

    test "the :plugins key is consumed and not passed onward" do
      assert {:ok, options} = Plugin.apply(plugins: [MinimalPlugin], target: "x")
      refute Keyword.has_key?(options, :plugins)
      assert options[:target] == "x"
    end

    test "no plugins is a passthrough" do
      assert {:ok, [target: "x"]} = Plugin.apply(target: "x")
    end
  end

  describe "ApiKey plugin" do
    alias Temporal.Client.Plugin.ApiKey

    test "sets :api_key from a string" do
      assert {:ok, options} = Plugin.apply(plugins: [{ApiKey, key: "secret"}])
      assert options[:api_key] == "secret"
    end

    test "sets :api_key from a function, so rotation works" do
      fun = fn -> "rotating" end
      assert {:ok, options} = Plugin.apply(plugins: [{ApiKey, key: fun}])
      assert options[:api_key] == fun
    end

    test "installs its refresh interceptor" do
      assert {:ok, options} = Plugin.apply(plugins: [{ApiKey, key: "secret"}])
      assert [{ApiKey.Interceptor, %{refresh: nil}}] = options[:interceptors]
    end

    test "requires a key" do
      assert {:error, {:plugin_failed, ApiKey, :missing_api_key}} =
               Plugin.apply(plugins: [{ApiKey, []}])
    end

    test "rejects a non-string, non-function key" do
      assert {:error, {:plugin_failed, ApiKey, {:invalid_api_key, 42}}} =
               Plugin.apply(plugins: [{ApiKey, key: 42}])
    end
  end

  describe "ApiKey refresh interceptor" do
    alias Temporal.Client.Plugin.ApiKey

    test "refreshes once and retries on UNAUTHENTICATED" do
      {:ok, agent} = Agent.start_link(fn -> %{refreshed: 0, calls: 0} end)

      refresh = fn -> Agent.update(agent, &%{&1 | refreshed: &1.refreshed + 1}) end

      next = fn _input ->
        calls = Agent.get_and_update(agent, &{&1.calls + 1, %{&1 | calls: &1.calls + 1}})

        if calls == 1,
          do: {:error, %GRPC.RPCError{status: 16, message: "expired"}},
          else: {:ok, :authorized}
      end

      assert {:ok, :authorized} =
               ApiKey.Interceptor.intercept(:client_rpc, %{}, next, %{refresh: refresh})

      assert %{refreshed: 1, calls: 2} = Agent.get(agent, & &1)
    end

    test "does not retry without a refresh function" do
      {:ok, agent} = Agent.start_link(fn -> 0 end)

      next = fn _input ->
        Agent.update(agent, &(&1 + 1))
        {:error, %GRPC.RPCError{status: 16, message: "expired"}}
      end

      assert {:error, %GRPC.RPCError{status: 16}} =
               ApiKey.Interceptor.intercept(:client_rpc, %{}, next, %{refresh: nil})

      assert Agent.get(agent, & &1) == 1
    end

    test "passes other errors through without refreshing" do
      refresh = fn -> flunk("must not refresh on a non-auth error") end
      next = fn _input -> {:error, %GRPC.RPCError{status: 5, message: "not found"}} end

      assert {:error, %GRPC.RPCError{status: 5}} =
               ApiKey.Interceptor.intercept(:client_rpc, %{}, next, %{refresh: refresh})
    end

    test "passes success through untouched" do
      next = fn _input -> {:ok, :fine} end

      assert {:ok, :fine} =
               ApiKey.Interceptor.intercept(:client_rpc, %{}, next, %{refresh: nil})
    end
  end
end
