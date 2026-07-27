defmodule Temporal.EnvConfig.TomlWriterTest do
  @moduledoc """
  `to_toml/1` is hand-rolled, because no maintained Elixir TOML *encoder* exists.

  That is only safe because the output is checked against a real parser: the round-trip property
  below is what turns a hand-written serialiser from a risk into an invariant. Escaping matters
  because `grpc_meta` keys and certificate data are operator-supplied.
  """

  use ExUnit.Case, async: true

  alias Temporal.EnvConfig
  alias Temporal.EnvConfig.Fixtures
  alias Temporal.EnvConfig.Profile
  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  defp round_trip(profiles) do
    {:ok, reparsed} =
      EnvConfig.load(source: {:data, EnvConfig.to_toml(profiles)}, disable_env: true)

    reparsed
  end

  test "survives a round trip through the parser" do
    profiles = %{
      "default" => %Profile{
        address: "localhost:7233",
        namespace: "default",
        grpc_meta: %{"x-tenant" => "acme"}
      },
      "prod" => %Profile{
        address: "prod.acct.tmprl.cloud:7233",
        namespace: "prod.acct",
        api_key: "secret",
        codec: %Codec{endpoint: "https://codec.example.test", auth: "Bearer t"}
      }
    }

    assert round_trip(profiles) == profiles
  end

  test "TLS tables survive, including the tri-state disabled flag" do
    profiles = %{
      "paths" => %Profile{
        address: "a",
        tls: %TLS{
          client_cert: {:path, "/certs/client.crt"},
          client_key: {:path, "/certs/client.key"},
          server_ca_cert: {:path, "/certs/ca.crt"},
          server_name: "internal",
          disable_host_verification: true
        }
      },
      "off" => %Profile{address: "b", tls: %TLS{disabled: true}}
    }

    assert round_trip(profiles) == profiles
  end

  test "inline PEM survives, newlines and all" do
    profiles = %{
      "mtls" => %Profile{
        address: "a",
        tls: %TLS{
          client_cert: {:data, Fixtures.read_cert("client.crt")},
          client_key: {:data, Fixtures.read_cert("client.key")}
        }
      }
    }

    assert round_trip(profiles) == profiles
  end

  test "values needing escaping survive" do
    profiles = %{
      "default" => %Profile{
        address: ~s(host "quoted" \\ backslash),
        namespace: "tab\there",
        grpc_meta: %{"x-quote\"key" => "line\nbreak"}
      }
    }

    assert round_trip(profiles) == profiles
  end

  test "a key that is not a bare TOML key is quoted" do
    profiles = %{"has.dots" => %Profile{address: "a", grpc_meta: %{"x.dotted" => "v"}}}

    assert round_trip(profiles) == profiles
  end

  test "an empty profile set produces parseable output" do
    assert round_trip(%{}) == %{}
  end

  test "the output is what another SDK would read" do
    toml = EnvConfig.to_toml(%{"default" => %Profile{address: "localhost:7233"}})

    assert toml =~ "[profile.default]"
    assert toml =~ ~s(address = "localhost:7233")
  end
end
