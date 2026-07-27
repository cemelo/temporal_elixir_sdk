defmodule Temporal.EnvConfig.PluginTest do
  @moduledoc """
  The plugin is what makes a profile usable without threading it through application code, so the
  behaviour that matters is the merge: which side wins, and what happens when the profile cannot
  be loaded.
  """

  use ExUnit.Case, async: true

  alias Temporal.EnvConfig.{Fixtures, Plugin}

  defp profile_options(extra \\ []) do
    {:ok, options} =
      Plugin.init(
        [source: Fixtures.source("config.toml"), disable_env: true, profile: "default"] ++ extra
      )

    options
  end

  describe "init/1" do
    test "resolves the configured profile into connect options" do
      options = profile_options()

      assert options[:target] == "localhost:7233"
      assert options[:namespace] == "default"
    end

    test "a bad profile fails the connection instead of connecting to something unintended" do
      assert {:error, %Temporal.EnvConfig.Error{}} =
               Plugin.init(
                 source: Fixtures.source("config.toml"),
                 disable_env: true,
                 profile: "nope"
               )
    end
  end

  describe "precedence" do
    test "options passed to connect/1 beat the profile" do
      merged = Plugin.connect_options(profile_options(), namespace: "billing")

      assert merged[:namespace] == "billing"
      assert merged[:target] == "localhost:7233"
    end

    test "gRPC metadata merges per header rather than being replaced" do
      merged = Plugin.connect_options(profile_options(), metadata: %{"traceparent" => "00-abc"})

      assert merged[:metadata]["traceparent"] == "00-abc"
      assert merged[:metadata]["other-header"] == "kept"
    end

    test "the call site wins on a colliding header" do
      merged =
        Plugin.connect_options(profile_options(), metadata: %{"other-header" => "override"})

      assert merged[:metadata]["other-header"] == "override"
    end

    test "no metadata on either side leaves the key absent" do
      merged = Plugin.connect_options([target: "a"], namespace: "n")

      refute Keyword.has_key?(merged, :metadata)
    end

    test "accepts metadata as a keyword list as well as a map" do
      merged = Plugin.connect_options([metadata: %{"a" => "1"}], metadata: [{"b", "2"}])

      assert merged[:metadata] == %{"a" => "1", "b" => "2"}
    end
  end

  describe "through Temporal.Client.Plugin.apply/1" do
    test "the plugin's options reach the connection options" do
      assert {:ok, options} =
               Temporal.Client.Plugin.apply(
                 plugins: [
                   {Plugin,
                    source: Fixtures.source("config.toml"), disable_env: true, profile: "staging"}
                 ]
               )

      assert options[:target] == "staging.example.test:7233"
      assert options[:tls][:server_name_override] == "staging.internal"
    end

    test "a failing plugin names itself in the error" do
      assert {:error, {:plugin_failed, Plugin, _reason}} =
               Temporal.Client.Plugin.apply(
                 plugins: [
                   {Plugin,
                    source: Fixtures.source("config.toml"), disable_env: true, profile: "nope"}
                 ]
               )
    end
  end
end
