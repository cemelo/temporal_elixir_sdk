defmodule Temporal.EnvConfig.ConnectOptionsTest do
  @moduledoc """
  The options a profile produces, and proof that `Temporal.Client.Connection` accepts them.

  The conversion is only worth anything if the transport agrees with it, so the load-bearing
  assertions here run the produced options through `Connection.connect_options/2` — which derives
  the real `:ssl` and adapter settings and opens no socket.
  """

  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.EnvConfig
  alias Temporal.EnvConfig.Fixtures
  alias Temporal.EnvConfig.Profile
  alias Temporal.EnvConfig.Profile.TLS

  defp connect_options(profile), do: EnvConfig.to_connect_options(profile)

  describe "scalars" do
    test "emits only the keys the profile carries" do
      assert connect_options(%Profile{address: "localhost:7233"}) == [target: "localhost:7233"]
      assert connect_options(%Profile{}) == []
    end

    test "carries namespace, api key, and gRPC metadata" do
      profile = %Profile{
        address: "localhost:7233",
        namespace: "prod",
        api_key: "secret",
        grpc_meta: %{"x-tenant" => "acme"}
      }

      options = connect_options(profile)

      assert options[:target] == "localhost:7233"
      assert options[:namespace] == "prod"
      assert options[:api_key] == "secret"
      assert options[:metadata] == %{"x-tenant" => "acme"}
    end

    test "omits empty gRPC metadata rather than sending an empty map" do
      refute Keyword.has_key?(connect_options(%Profile{address: "a"}), :metadata)
    end
  end

  describe "TLS enablement" do
    test "no tls table and no api key leaves :tls unset, so the scheme decides" do
      refute Keyword.has_key?(connect_options(%Profile{address: "localhost:7233"}), :tls)
    end

    test "an api key implies TLS" do
      assert connect_options(%Profile{address: "a", api_key: "k"})[:tls] == true
    end

    test "disabled = true wins over an api key" do
      profile = %Profile{address: "a", api_key: "k", tls: %TLS{disabled: true}}

      assert connect_options(profile)[:tls] == false
    end

    test "an otherwise-empty tls table means TLS on with defaults" do
      assert connect_options(%Profile{address: "a", tls: %TLS{disabled: false}})[:tls] == true
    end
  end

  describe "TLS material" do
    test "paths become the *_file options OTP reads itself" do
      profile = %Profile{
        address: "a",
        tls: %TLS{
          client_cert: {:path, "/certs/client.crt"},
          client_key: {:path, "/certs/client.key"},
          server_ca_cert: {:path, "/certs/ca.crt"}
        }
      }

      tls = connect_options(profile)[:tls]

      assert tls[:client_cert_file] == "/certs/client.crt"
      assert tls[:client_key_file] == "/certs/client.key"
      assert tls[:server_root_ca_cert_file] == "/certs/ca.crt"
    end

    test "inline PEM becomes the inline options" do
      pem = Fixtures.read_cert("client.crt")
      profile = %Profile{address: "a", tls: %TLS{client_cert: {:data, pem}}}

      assert connect_options(profile)[:tls][:client_cert] == pem
    end

    test "server_name and disable_host_verification map onto the ssl settings" do
      profile = %Profile{
        address: "a",
        tls: %TLS{server_name: "internal.example", disable_host_verification: true}
      }

      tls = connect_options(profile)[:tls]

      assert tls[:server_name_override] == "internal.example"
      assert tls[:verify] == :verify_none
    end
  end

  describe "the transport accepts what we produce" do
    test "an mTLS profile with inline PEM derives real ssl credentials" do
      {:ok, profiles} = EnvConfig.load(source: Fixtures.source("mtls_inline.toml"))
      options = connect_options(profiles["default"])

      derived = Connection.connect_options(options[:target], options)

      assert %GRPC.Credential{ssl: ssl} = derived[:cred]
      assert Keyword.has_key?(ssl, :cert)
      assert Keyword.has_key?(ssl, :key)
      assert ssl[:verify] == :verify_peer
    end

    test "certificate paths reach ssl as files" do
      profile = %Profile{
        address: "https://a:7233",
        tls: %TLS{
          client_cert: {:path, Fixtures.cert_path("client.crt")},
          client_key: {:path, Fixtures.cert_path("client.key")},
          server_ca_cert: {:path, Fixtures.cert_path("ca.crt")}
        }
      }

      options = connect_options(profile)
      derived = Connection.connect_options(options[:target], options)

      assert %GRPC.Credential{ssl: ssl} = derived[:cred]
      assert ssl[:certfile] == Fixtures.cert_path("client.crt")
      assert ssl[:keyfile] == Fixtures.cert_path("client.key")
      assert ssl[:cacertfile] == Fixtures.cert_path("ca.crt")
    end

    test "a disabled-TLS profile derives no credentials" do
      {:ok, profiles} = EnvConfig.load(source: Fixtures.source("config.toml"))
      options = connect_options(profiles["plaintext"])

      refute Keyword.has_key?(Connection.connect_options(options[:target], options), :cred)
    end

    test "disable_host_verification actually reaches ssl" do
      profile = %Profile{address: "https://a:7233", tls: %TLS{disable_host_verification: true}}
      options = connect_options(profile)

      assert %GRPC.Credential{ssl: ssl} =
               Connection.connect_options(options[:target], options)[:cred]

      assert ssl[:verify] == :verify_none
    end
  end

  describe "connect_options/1" do
    test "resolves a profile and converts it in one step" do
      assert {:ok, options} =
               EnvConfig.connect_options(
                 source: Fixtures.source("config.toml"),
                 profile: "prod",
                 disable_env: true
               )

      assert options[:namespace] == "prod.acct"
      assert options[:api_key] == "file-api-key"
      assert options[:tls] == true
    end

    test "the bang form raises the error rather than returning it" do
      assert_raise Temporal.EnvConfig.Error, fn ->
        EnvConfig.connect_options!(
          source: Fixtures.source("config.toml"),
          profile: "nope",
          disable_env: true
        )
      end
    end
  end
end
