defmodule Temporal.Testing.DevServerArgsTest do
  @moduledoc """
  `create_local/1` takes named server options rather than hand-built CLI flags.

  These assert the derived command line without downloading or starting a server, which is the
  only way to cover the flags on a machine with no Temporal CLI.
  """

  use ExUnit.Case, async: true

  alias Temporal.Testing.TestWorkflowEnvironment, as: Env

  test "the default is a headless in-memory server on the given port" do
    assert Env.dev_server_args(7300) ==
             ["server", "start-dev", "--ip", "127.0.0.1", "--port", "7300", "--headless"]
  end

  test "a bind address is honoured" do
    assert ["server", "start-dev", "--ip", "0.0.0.0" | _] = Env.dev_server_args(7233, "0.0.0.0")
  end

  test "a namespace is created at startup" do
    args = Env.dev_server_args(7300, "127.0.0.1", namespace: "billing")

    assert flag(args, "--namespace") == "billing"
  end

  test "search attributes are registered with their CLI type names" do
    args =
      Env.dev_server_args(7300, "127.0.0.1",
        search_attributes: [CustomKeyword: :keyword, CustomInt: :int, Tags: :keyword_list]
      )

    assert flags(args, "--search-attribute") == [
             "CustomKeyword=Keyword",
             "CustomInt=Int",
             "Tags=KeywordList"
           ]
  end

  test "search attributes also accept string names" do
    args = Env.dev_server_args(7300, "127.0.0.1", search_attributes: [{"Order Id", :text}])

    assert flags(args, "--search-attribute") == ["Order Id=Text"]
  end

  test "an unknown search attribute type is named, not left to fail as a connect timeout" do
    assert_raise ArgumentError, ~r/unknown Search Attribute type :uuid/, fn ->
      Env.dev_server_args(7300, "127.0.0.1", search_attributes: [Custom: :uuid])
    end
  end

  test "a db filename makes the server persistent" do
    args = Env.dev_server_args(7300, "127.0.0.1", db_filename: "/tmp/temporal.sqlite")

    assert flag(args, "--db-filename") == "/tmp/temporal.sqlite"
  end

  describe "the Web UI" do
    test "is off by default, so parallel environments do not race for a second port" do
      assert "--headless" in Env.dev_server_args(7300)
    end

    test "a ui port turns it on without also asking for it" do
      args = Env.dev_server_args(7300, "127.0.0.1", ui_port: 9000)

      assert flag(args, "--ui-port") == "9000"
      refute "--headless" in args
    end

    test "ui: true derives the port from the server port" do
      args = Env.dev_server_args(7300, "127.0.0.1", ui: true)

      assert flag(args, "--ui-port") == "8300"
    end

    test "ui: false wins over a ui port" do
      args = Env.dev_server_args(7300, "127.0.0.1", ui: false, ui_port: 9000)

      assert "--headless" in args
      refute "--ui-port" in args
    end
  end

  test "log format and level are passed through" do
    args = Env.dev_server_args(7300, "127.0.0.1", log_format: :json, log_level: "debug")

    assert flag(args, "--log-format") == "json"
    assert flag(args, "--log-level") == "debug"
  end

  test "extra args come last, so they can override a derived flag" do
    args = Env.dev_server_args(7300, "127.0.0.1", extra_args: ["--dynamic-config-value", "a=1"])

    assert Enum.take(args, -2) == ["--dynamic-config-value", "a=1"]
  end

  defp flag(args, name) do
    args
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.find_value(fn [key, value] -> if key == name, do: value end)
  end

  defp flags(args, name) do
    args
    |> Enum.chunk_every(2, 1, :discard)
    |> Enum.filter(fn [key, _value] -> key == name end)
    |> Enum.map(fn [_key, value] -> value end)
  end
end
