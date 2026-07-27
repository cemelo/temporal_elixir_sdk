defmodule Temporal.EnvConfig.EnvOverridesTest do
  @moduledoc """
  The `TEMPORAL_*` overlay, including the four places this deliberately does not behave like the
  TypeScript SDK.

  The environment is supplied as a map on every call, so nothing here mutates process state and the
  file is `async: true`.
  """

  use ExUnit.Case, async: true

  import Temporal.EnvConfig.Fixtures

  alias Temporal.EnvConfig
  alias Temporal.EnvConfig.{Error, Profile}
  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  describe "scalar overrides" do
    test "every scalar variable overrides the file" do
      env = %{
        "TEMPORAL_ADDRESS" => "env.example.test:7233",
        "TEMPORAL_NAMESPACE" => "env-namespace",
        "TEMPORAL_API_KEY" => "env-api-key"
      }

      assert {:ok, profile} =
               EnvConfig.load_profile(source: source("config.toml"), profile: "prod", env: env)

      assert profile.address == "env.example.test:7233"
      assert profile.namespace == "env-namespace"
      assert profile.api_key == "env-api-key"
    end

    test "an unset variable leaves the file value alone" do
      assert {:ok, profile} =
               EnvConfig.load_profile(
                 source: source("config.toml"),
                 profile: "prod",
                 env: %{"TEMPORAL_NAMESPACE" => "env-namespace"}
               )

      assert profile.address == "prod.acct.tmprl.cloud:7233"
      assert profile.api_key == "file-api-key"
      assert profile.namespace == "env-namespace"
    end

    test "the environment alone is a complete configuration" do
      env = %{
        "TEMPORAL_ADDRESS" => "only-env:7233",
        "TEMPORAL_NAMESPACE" => "ns",
        "TEMPORAL_API_KEY" => "key"
      }

      assert {:ok, %Profile{address: "only-env:7233", namespace: "ns", api_key: "key"}} =
               EnvConfig.load_profile(disable_file: true, env: env)
    end

    test ":disable_env leaves the file untouched" do
      env = %{"TEMPORAL_ADDRESS" => "env.example.test:7233"}

      assert {:ok, %Profile{address: "localhost:7233"}} =
               EnvConfig.load_profile(source: source("config.toml"), disable_env: true, env: env)
    end
  end

  describe "TLS variables" do
    test "every TLS variable overrides the file" do
      env = %{
        "TEMPORAL_TLS" => "true",
        "TEMPORAL_TLS_SERVER_NAME" => "env.internal",
        "TEMPORAL_TLS_DISABLE_HOST_VERIFICATION" => "true",
        "TEMPORAL_TLS_CLIENT_CERT_PATH" => "/env/client.crt",
        "TEMPORAL_TLS_CLIENT_KEY_PATH" => "/env/client.key",
        "TEMPORAL_TLS_SERVER_CA_CERT_PATH" => "/env/ca.crt"
      }

      assert {:ok, %Profile{tls: tls}} = EnvConfig.load_profile(disable_file: true, env: env)

      assert %TLS{
               disabled: false,
               server_name: "env.internal",
               disable_host_verification: true,
               client_cert: {:path, "/env/client.crt"},
               client_key: {:path, "/env/client.key"},
               server_ca_cert: {:path, "/env/ca.crt"}
             } = tls
    end

    test "inline certificate data arrives from the environment too" do
      env = %{
        "TEMPORAL_TLS_CLIENT_CERT_DATA" => "cert-pem",
        "TEMPORAL_TLS_CLIENT_KEY_DATA" => "key-pem",
        "TEMPORAL_TLS_SERVER_CA_CERT_DATA" => "ca-pem"
      }

      assert {:ok, %Profile{tls: tls}} = EnvConfig.load_profile(disable_file: true, env: env)
      assert tls.client_cert == {:data, "cert-pem"}
      assert tls.client_key == {:data, "key-pem"}
      assert tls.server_ca_cert == {:data, "ca-pem"}
    end

    test "no TLS variable at all leaves an absent tls table absent" do
      assert {:ok, %Profile{tls: nil}} =
               EnvConfig.load_profile(source: source("config.toml"), env: %{})
    end

    test "a TLS variable merges into, rather than replaces, the file's table" do
      env = %{"TEMPORAL_TLS_SERVER_NAME" => "override.internal"}

      assert {:ok, %Profile{tls: tls}} =
               EnvConfig.load_profile(source: source("config.toml"), profile: "staging", env: env)

      assert tls.server_name == "override.internal"
      assert tls.disable_host_verification == true
      assert tls.disabled == false
    end

    test "TEMPORAL_TLS enables TLS — the TypeScript SDK inverts it" do
      assert {:ok, %Profile{tls: %TLS{disabled: false}}} =
               EnvConfig.load_profile(disable_file: true, env: %{"TEMPORAL_TLS" => "true"})

      assert {:ok, %Profile{tls: %TLS{disabled: true}}} =
               EnvConfig.load_profile(disable_file: true, env: %{"TEMPORAL_TLS" => "false"})

      assert EnvConfig.connect_options!(disable_file: true, env: %{"TEMPORAL_TLS" => "true"}) ==
               [tls: true]

      assert EnvConfig.connect_options!(disable_file: true, env: %{"TEMPORAL_TLS" => "0"}) ==
               [tls: false]
    end

    test "TEMPORAL_TLS overrides a file that disabled TLS" do
      assert {:ok, %Profile{tls: %TLS{disabled: false}}} =
               EnvConfig.load_profile(
                 source: source("config.toml"),
                 profile: "plaintext",
                 env: %{"TEMPORAL_TLS" => "1"}
               )
    end
  end

  describe "boolean parsing" do
    test "is case-insensitive and accepts the usual spellings" do
      for value <- ~w(1 t T true TRUE True y Y yes YES on ON) do
        assert tls_disabled(value) == false, "expected #{inspect(value)} to enable TLS"
      end

      for value <- ~w(0 f F false FALSE False n N no NO off OFF) do
        assert tls_disabled(value) == true, "expected #{inspect(value)} to disable TLS"
      end
    end

    test "surrounding whitespace is tolerated" do
      assert {:ok, %Profile{tls: %TLS{disabled: false}}} =
               EnvConfig.load_profile(disable_file: true, env: %{"TEMPORAL_TLS" => "  true \n"})
    end

    test "an unrecognized value is an error, not a silent false" do
      assert {:error, %Error{reason: :invalid_boolean, message: message}} =
               EnvConfig.load_profile(disable_file: true, env: %{"TEMPORAL_TLS" => "ja"})

      assert message =~ "TEMPORAL_TLS"
      assert message =~ ~s("ja")

      assert {:error, %Error{reason: :invalid_boolean, message: message}} =
               EnvConfig.load_profile(
                 disable_file: true,
                 env: %{"TEMPORAL_TLS_DISABLE_HOST_VERIFICATION" => "maybe"}
               )

      assert message =~ "TEMPORAL_TLS_DISABLE_HOST_VERIFICATION"
    end
  end

  describe "grpc metadata" do
    test "every underscore in a header name becomes a hyphen" do
      env = %{"TEMPORAL_GRPC_META_MY_CUSTOM_HEADER" => "value"}

      assert {:ok, %Profile{grpc_meta: meta}} =
               EnvConfig.load_profile(disable_file: true, env: env)

      assert meta == %{"my-custom-header" => "value"}
      refute Map.has_key?(meta, "my-custom_header")
    end

    test "header names are lower-cased, from the file and from the environment alike" do
      toml = ~s([profile.default.grpc_meta]\nUpper_Case = "from-file"\n)

      assert {:ok, %Profile{grpc_meta: meta}} =
               EnvConfig.load_profile(
                 source: {:data, toml},
                 env: %{"TEMPORAL_GRPC_META_ANOTHER_ONE" => "from-env"}
               )

      assert meta == %{"upper-case" => "from-file", "another-one" => "from-env"}
    end

    test "the environment overrides a header the file set" do
      env = %{"TEMPORAL_GRPC_META_SOME_HEADER" => "env-value"}

      assert {:ok, %Profile{grpc_meta: meta}} =
               EnvConfig.load_profile(source: source("config.toml"), env: env)

      assert meta == %{"some-header" => "env-value", "other-header" => "kept"}
    end

    test "an empty value removes a header, the only way an environment can unset one" do
      env = %{"TEMPORAL_GRPC_META_SOME_HEADER" => ""}

      assert {:ok, %Profile{grpc_meta: meta}} =
               EnvConfig.load_profile(source: source("config.toml"), env: env)

      assert meta == %{"other-header" => "kept"}
    end

    test "unrelated variables are ignored" do
      env = %{"TEMPORAL_GRPC_METADATA" => "no", "GRPC_META_X" => "no", "PATH" => "/usr/bin"}

      assert {:ok, %Profile{grpc_meta: %{}}} =
               EnvConfig.load_profile(disable_file: true, env: env)
    end

    test "a non-string value in the file is an error" do
      assert {:error, %Error{reason: :invalid_value, message: message}} =
               EnvConfig.load(
                 source: {:data, ~s([profile.default.grpc_meta]\ncount = 3\n)},
                 env: %{}
               )

      assert message =~ "profile.default.grpc_meta.count must be a string"
    end
  end

  describe "codec variables" do
    test "override the file but never reach connect options" do
      env = %{
        "TEMPORAL_CODEC_ENDPOINT" => "https://env-codec.example.test",
        "TEMPORAL_CODEC_AUTH" => "Bearer env-token"
      }

      assert {:ok, %Profile{codec: codec} = profile} =
               EnvConfig.load_profile(source: source("config.toml"), profile: "prod", env: env)

      assert %Codec{endpoint: "https://env-codec.example.test", auth: "Bearer env-token"} = codec

      options = EnvConfig.to_connect_options(profile)
      refute Keyword.has_key?(options, :codec)
      refute Keyword.has_key?(options, :payload_codecs)
    end
  end

  describe "loader variables" do
    test "TEMPORAL_PROFILE and TEMPORAL_CONFIG_FILE steer the loader, not a profile field" do
      env = %{
        "TEMPORAL_CONFIG_FILE" => path("config.toml"),
        "TEMPORAL_PROFILE" => "staging"
      }

      assert {:ok, %Profile{address: "staging.example.test:7233"}} =
               EnvConfig.load_profile(env: env, os_type: {:unix, :linux})
    end
  end

  defp tls_disabled(value) do
    EnvConfig.load_profile!(disable_file: true, env: %{"TEMPORAL_TLS" => value}).tls.disabled
  end
end
