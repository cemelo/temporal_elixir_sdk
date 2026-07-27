defmodule Temporal.EnvConfig.FileLoadingTest do
  @moduledoc """
  File discovery, TOML parsing, strict validation, and profile selection.

  Every test supplies `:env` and `:os_type` explicitly, so nothing here reads the real environment
  or the real operating system and the whole file runs `async: true`. That is not only a speed
  concern: `System.put_env/2` is global, so an environment-mutating suite cannot assert the
  per-OS default paths at all without serialising every test in the project.
  """

  use ExUnit.Case, async: true

  import Temporal.EnvConfig.Fixtures

  alias Temporal.EnvConfig
  alias Temporal.EnvConfig.{Error, Profile}
  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  @linux {:unix, :linux}
  @darwin {:unix, :darwin}
  @win32 {:win32, :nt}

  describe "load/1" do
    test "returns every profile in the file, keyed by name" do
      assert {:ok, profiles} = EnvConfig.load(source: source("config.toml"), env: %{})

      assert profiles |> Map.keys() |> Enum.sort() == ~w(default plaintext prod staging)

      assert %Profile{address: "localhost:7233", namespace: "default", tls: nil} =
               profiles["default"]

      assert %Profile{
               address: "prod.acct.tmprl.cloud:7233",
               namespace: "prod.acct",
               api_key: "file-api-key",
               codec: %Codec{endpoint: "https://codec.example.test", auth: "Bearer codec-token"}
             } = profiles["prod"]

      assert %Profile{
               tls: %TLS{
                 disabled: false,
                 server_name: "staging.internal",
                 disable_host_verification: true
               }
             } = profiles["staging"]

      assert %Profile{tls: %TLS{disabled: true}} = profiles["plaintext"]
    end

    test "does not overlay the environment — a profile map is a picture of the file" do
      assert {:ok, profiles} =
               EnvConfig.load(
                 source: source("config.toml"),
                 env: %{"TEMPORAL_ADDRESS" => "from-env:7233"}
               )

      assert profiles["default"].address == "localhost:7233"
    end

    test "accepts an in-memory source" do
      toml = ~s([profile.default]\naddress = "inline:7233"\n)

      assert {:ok, %{"default" => %Profile{address: "inline:7233"}}} =
               EnvConfig.load(source: {:data, toml}, env: %{})
    end

    test "an empty file yields no profiles" do
      assert {:ok, %{}} = EnvConfig.load(source: {:data, ""}, env: %{})
    end

    test "normalizes grpc_meta keys read from the file" do
      assert {:ok, profiles} = EnvConfig.load(source: source("config.toml"), env: %{})

      assert profiles["default"].grpc_meta == %{
               "some-header" => "file-value",
               "other-header" => "kept"
             }
    end
  end

  describe "source resolution" do
    test "a missing file is not an error, at the default location or an explicit one" do
      home = tmp_dir("missing")

      assert {:ok, %Profile{address: nil}} =
               EnvConfig.load_profile(env: %{"HOME" => home}, os_type: @linux)

      assert {:ok, %Profile{address: nil}} =
               EnvConfig.load_profile(
                 source: {:path, Path.join(home, "nope.toml")},
                 env: %{},
                 os_type: @linux
               )

      assert {:ok, %Profile{address: nil}} =
               EnvConfig.load_profile(
                 env: %{"TEMPORAL_CONFIG_FILE" => Path.join(home, "nope.toml")},
                 os_type: @linux
               )
    end

    test "a read error that is not 'missing' is reported" do
      dir = tmp_dir("unreadable")

      assert {:error, %Error{reason: :file_read_error}} =
               EnvConfig.load_profile(source: {:path, dir}, env: %{})
    end

    test ":source wins over TEMPORAL_CONFIG_FILE, which wins over the default path" do
      dir = tmp_dir("precedence")
      default = write!(dir, "temporalio/temporal.toml", profile_toml("default:1"))
      pointed = write!(dir, "pointed.toml", profile_toml("pointed:2"))
      explicit = write!(dir, "explicit.toml", profile_toml("explicit:3"))

      env = %{"XDG_CONFIG_HOME" => dir, "TEMPORAL_CONFIG_FILE" => pointed}

      assert {:ok, %Profile{address: "explicit:3"}} =
               EnvConfig.load_profile(source: {:path, explicit}, env: env, os_type: @linux)

      assert {:ok, %Profile{address: "pointed:2"}} =
               EnvConfig.load_profile(env: env, os_type: @linux)

      assert {:ok, %Profile{address: "default:1"}} =
               EnvConfig.load_profile(
                 env: Map.delete(env, "TEMPORAL_CONFIG_FILE"),
                 os_type: @linux
               )

      assert File.exists?(default)
    end

    test ":disable_file skips the file entirely, including an explicit :source" do
      assert {:ok, %Profile{address: nil, namespace: nil}} =
               EnvConfig.load_profile(
                 source: source("config.toml"),
                 disable_file: true,
                 env: %{}
               )
    end

    test "disabling both file and environment is an error" do
      assert {:error, %Error{reason: :sources_disabled}} =
               EnvConfig.load_profile(disable_file: true, disable_env: true, env: %{})
    end
  end

  describe "default config path" do
    test "on Windows it is %APPDATA%/temporalio/temporal.toml" do
      dir = tmp_dir("win32")
      write!(dir, "temporalio/temporal.toml", profile_toml("windows:7233"))

      assert {:ok, %Profile{address: "windows:7233"}} =
               EnvConfig.load_profile(env: %{"APPDATA" => dir}, os_type: @win32)

      assert {:ok, %Profile{address: nil}} =
               EnvConfig.load_profile(env: %{"HOME" => dir}, os_type: @win32)
    end

    test "on macOS it is $HOME/Library/Application Support/temporalio/temporal.toml" do
      dir = tmp_dir("darwin")

      write!(
        dir,
        "Library/Application Support/temporalio/temporal.toml",
        profile_toml("mac:7233")
      )

      assert {:ok, %Profile{address: "mac:7233"}} =
               EnvConfig.load_profile(env: %{"HOME" => dir}, os_type: @darwin)

      assert {:ok, %Profile{address: nil}} =
               EnvConfig.load_profile(env: %{"XDG_CONFIG_HOME" => dir}, os_type: @darwin)
    end

    test "elsewhere it is $XDG_CONFIG_HOME/temporalio/temporal.toml" do
      dir = tmp_dir("xdg")
      write!(dir, "temporalio/temporal.toml", profile_toml("xdg:7233"))

      assert {:ok, %Profile{address: "xdg:7233"}} =
               EnvConfig.load_profile(env: %{"XDG_CONFIG_HOME" => dir}, os_type: @linux)
    end

    test "elsewhere, without XDG_CONFIG_HOME, it is $HOME/.config" do
      dir = tmp_dir("dotconfig")
      write!(dir, ".config/temporalio/temporal.toml", profile_toml("dotconfig:7233"))

      assert {:ok, %Profile{address: "dotconfig:7233"}} =
               EnvConfig.load_profile(env: %{"HOME" => dir}, os_type: @linux)
    end

    test "a relative XDG_CONFIG_HOME disables the default file rather than falling back to HOME" do
      dir = tmp_dir("relative-xdg")
      write!(dir, ".config/temporalio/temporal.toml", profile_toml("should-not-load:7233"))
      write!(dir, "relative/temporalio/temporal.toml", profile_toml("also-not:7233"))

      env = %{"HOME" => dir, "XDG_CONFIG_HOME" => "relative"}

      assert {:ok, %Profile{address: nil}} = EnvConfig.load_profile(env: env, os_type: @linux)
    end

    test "no HOME and no XDG_CONFIG_HOME simply means no default file" do
      assert {:ok, %Profile{address: nil}} = EnvConfig.load_profile(env: %{}, os_type: @linux)
      assert {:ok, %Profile{address: nil}} = EnvConfig.load_profile(env: %{}, os_type: @darwin)
      assert {:ok, %Profile{address: nil}} = EnvConfig.load_profile(env: %{}, os_type: @win32)
    end
  end

  describe "profile selection" do
    test ":profile beats TEMPORAL_PROFILE, which beats \"default\"" do
      env = %{"TEMPORAL_PROFILE" => "staging"}

      assert {:ok, %Profile{address: "prod.acct.tmprl.cloud:7233"}} =
               EnvConfig.load_profile(source: source("config.toml"), profile: "prod", env: env)

      assert {:ok, %Profile{address: "staging.example.test:7233"}} =
               EnvConfig.load_profile(source: source("config.toml"), env: env)

      assert {:ok, %Profile{address: "localhost:7233"}} =
               EnvConfig.load_profile(source: source("config.toml"), env: %{})
    end

    test "a named profile that is absent is an error, however it was named" do
      assert {:error, %Error{reason: :profile_not_found, message: message}} =
               EnvConfig.load_profile(source: source("config.toml"), profile: "nope", env: %{})

      assert message =~ ~s("nope")

      assert {:error, %Error{reason: :profile_not_found}} =
               EnvConfig.load_profile(
                 source: source("config.toml"),
                 env: %{"TEMPORAL_PROFILE" => "nope"}
               )
    end

    test "an absent \"default\" is not an error — it is the environment-only case" do
      toml = ~s([profile.other]\naddress = "other:7233"\n)

      assert {:ok, %Profile{address: "env:7233"}} =
               EnvConfig.load_profile(
                 source: {:data, toml},
                 env: %{"TEMPORAL_ADDRESS" => "env:7233"}
               )
    end
  end

  describe "strict mode" do
    test "rejects an unrecognized top-level key" do
      assert {:error, %Error{reason: :unrecognized_keys, message: message}} =
               EnvConfig.load(
                 source: source("strict_unknown_top_level.toml"),
                 strict: true,
                 env: %{}
               )

      assert message =~ "top level"
      assert message =~ "version"
    end

    test "rejects an unrecognized profile key" do
      assert {:error, %Error{reason: :unrecognized_keys, message: message}} =
               EnvConfig.load(
                 source: source("strict_unknown_profile.toml"),
                 strict: true,
                 env: %{}
               )

      assert message =~ "profile.default"
      assert message =~ "identity"
    end

    test "rejects an unrecognized tls key" do
      assert {:error, %Error{reason: :unrecognized_keys, message: message}} =
               EnvConfig.load(source: source("strict_unknown_tls.toml"), strict: true, env: %{})

      assert message =~ "profile.default.tls"
      assert message =~ "insecure_skip_verify"
    end

    test "rejects an unrecognized codec key" do
      assert {:error, %Error{reason: :unrecognized_keys, message: message}} =
               EnvConfig.load(source: source("strict_unknown_codec.toml"), strict: true, env: %{})

      assert message =~ "profile.default.codec"
      assert message =~ "timeout"
    end

    test "accepts disable_host_verification, which the TypeScript allowlist omits" do
      toml = ~s([profile.default.tls]\ndisable_host_verification = true\n)

      assert {:ok, %{"default" => %Profile{tls: %TLS{disable_host_verification: true}}}} =
               EnvConfig.load(source: {:data, toml}, strict: true, env: %{})
    end

    test "all four unknown-key cases pass without :strict" do
      for fixture <- ~w(strict_unknown_top_level strict_unknown_profile strict_unknown_tls
                        strict_unknown_codec) do
        assert {:ok, _} = EnvConfig.load(source: source("#{fixture}.toml"), env: %{})
      end
    end
  end

  describe "malformed files" do
    test "profile must be a table" do
      assert {:error, %Error{reason: :not_a_table, message: message}} =
               EnvConfig.load(source: source("profile_not_a_table.toml"), env: %{})

      assert message =~ "profile must be a table"
    end

    test "each profile must be a table" do
      assert {:error, %Error{reason: :not_a_table, message: message}} =
               EnvConfig.load(source: source("named_profile_not_a_table.toml"), env: %{})

      assert message =~ "profile.dev must be a table"
    end

    test "tls and codec must be tables" do
      assert {:error, %Error{reason: :not_a_table, message: tls}} =
               EnvConfig.load(source: source("tls_not_a_table.toml"), env: %{})

      assert tls =~ "profile.default.tls must be a table"

      assert {:error, %Error{reason: :not_a_table, message: codec}} =
               EnvConfig.load(source: source("codec_not_a_table.toml"), env: %{})

      assert codec =~ "profile.default.codec must be a table"
    end

    test "shape errors are reported without :strict, because they are typos and not extensions" do
      assert {:error, %Error{reason: :not_a_table}} =
               EnvConfig.load(source: source("tls_not_a_table.toml"), strict: false, env: %{})
    end

    test "invalid TOML is an error" do
      assert {:error, %Error{reason: :invalid_toml, message: message}} =
               EnvConfig.load(source: source("invalid.toml"), env: %{})

      assert message =~ "invalid TOML"
    end

    test "a scalar of the wrong type is an error" do
      assert {:error, %Error{reason: :invalid_value, message: message}} =
               EnvConfig.load(source: {:data, ~s([profile.default]\naddress = 7233\n)}, env: %{})

      assert message =~ "profile.default.address must be a string"

      assert {:error, %Error{reason: :invalid_value}} =
               EnvConfig.load(
                 source: {:data, ~s([profile.default.tls]\ndisabled = "yes"\n)},
                 env: %{}
               )
    end
  end

  describe "certificate sources" do
    test "a path and inline data for the same certificate conflict" do
      assert {:error, %Error{reason: :conflicting_cert_source, message: message}} =
               EnvConfig.load(source: source("conflicting_cert.toml"), env: %{})

      assert message =~ "client_cert_path"
      assert message =~ "client_cert_data"
    end

    test "the conflict is detected across the file/environment boundary too" do
      toml = ~s([profile.default.tls]\nclient_key_path = "/etc/temporal/client.key"\n)

      assert {:error, %Error{reason: :conflicting_cert_source, message: message}} =
               EnvConfig.load_profile(
                 source: {:data, toml},
                 env: %{"TEMPORAL_TLS_CLIENT_KEY_DATA" => "-----BEGIN PRIVATE KEY-----"}
               )

      assert message =~ "client_key_path"
    end

    test "paths and data are kept distinct rather than being read eagerly" do
      toml = """
      [profile.default.tls]
      client_cert_path = "/etc/temporal/client.crt"
      client_key_data = "inline-key"
      """

      assert {:ok, %Profile{tls: tls}} = EnvConfig.load_profile(source: {:data, toml}, env: %{})
      assert tls.client_cert == {:path, "/etc/temporal/client.crt"}
      assert tls.client_key == {:data, "inline-key"}
    end
  end

  describe "option validation" do
    test "an unknown option is a programming error, not a silently ignored one" do
      assert_raise ArgumentError, ~r/unknown option\(s\) \[:prof\]/, fn ->
        EnvConfig.load_profile(prof: "typo")
      end
    end

    test "a malformed :source is rejected loudly" do
      assert_raise ArgumentError, ~r/:source must be/, fn ->
        EnvConfig.load(source: "config.toml", env: %{})
      end
    end
  end

  describe "bang variants" do
    test "return the value or raise the error" do
      assert %{"default" => %Profile{}} = EnvConfig.load!(source: source("config.toml"), env: %{})
      assert %Profile{} = EnvConfig.load_profile!(source: source("config.toml"), env: %{})
      assert [_ | _] = EnvConfig.connect_options!(source: source("config.toml"), env: %{})

      assert_raise Error, ~r/not found/, fn ->
        EnvConfig.load_profile!(source: source("config.toml"), profile: "nope", env: %{})
      end
    end
  end

  defp profile_toml(address), do: ~s([profile.default]\naddress = "#{address}"\n)
end
