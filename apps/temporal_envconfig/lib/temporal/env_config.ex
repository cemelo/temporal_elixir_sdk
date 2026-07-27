defmodule Temporal.EnvConfig do
  @moduledoc """
  Temporal client connection settings from a TOML profile file and `TEMPORAL_*` environment
  variables.

  Every other Temporal SDK ships this loader, and they all read the same file. That is the point:
  an operator writes `~/.config/temporalio/temporal.toml` once and the CLI, a Go worker, a Python
  script and an Elixir release all reach the same server with the same credentials. Hand-assembling
  `Temporal.Client.connect/1` options from `System.get_env/1` in each application not only
  duplicates the work, it quietly opts that application out of the shared file.

      {:ok, options} = Temporal.EnvConfig.connect_options()
      {:ok, client} = Temporal.Client.connect(options)

  Or, without threading options through your own code:

      Temporal.Client.connect(plugins: [{Temporal.EnvConfig.Plugin, profile: "prod"}])

  ## Where the file comes from

  The first of these that yields data wins:

    1. the `:source` option — `{:path, path}` or `{:data, toml_binary}`
    2. `TEMPORAL_CONFIG_FILE`
    3. `temporalio/temporal.toml` under the per-OS user config directory: `%APPDATA%` on Windows,
       `$HOME/Library/Application Support` on macOS, and `$XDG_CONFIG_HOME` — or `$HOME/.config`
       when that is unset — elsewhere. A *relative* `XDG_CONFIG_HOME` disables the default file
       rather than being resolved against the working directory, as the XDG spec requires.

  A file that does not exist is not an error; the environment alone is a complete configuration.
  Any other read failure, and any TOML syntax error, is reported.

  The profile is the `:profile` option, else `TEMPORAL_PROFILE`, else `"default"`. A profile named
  explicitly and then not found is an error. A missing `"default"` is not — that is simply the
  no-file case.

  ## TOML keys

  | TOML key                            | Environment variable                     | Becomes |
  | ----------------------------------- | ---------------------------------------- | ------- |
  | `address`                           | `TEMPORAL_ADDRESS`                       | `:target` |
  | `namespace`                         | `TEMPORAL_NAMESPACE`                     | `:namespace` |
  | `api_key`                           | `TEMPORAL_API_KEY`                       | `:api_key` |
  | `tls.disabled`                      | `TEMPORAL_TLS` (inverted; see below)     | `tls: false` |
  | `tls.server_name`                   | `TEMPORAL_TLS_SERVER_NAME`               | `tls: [server_name_override: _]` |
  | `tls.disable_host_verification`     | `TEMPORAL_TLS_DISABLE_HOST_VERIFICATION` | `tls: [verify: :verify_none]` |
  | `tls.client_cert_path`              | `TEMPORAL_TLS_CLIENT_CERT_PATH`          | `tls: [client_cert_file: _]` |
  | `tls.client_cert_data`              | `TEMPORAL_TLS_CLIENT_CERT_DATA`          | `tls: [client_cert: _]` |
  | `tls.client_key_path`               | `TEMPORAL_TLS_CLIENT_KEY_PATH`           | `tls: [client_key_file: _]` |
  | `tls.client_key_data`               | `TEMPORAL_TLS_CLIENT_KEY_DATA`           | `tls: [client_key: _]` |
  | `tls.server_ca_cert_path`           | `TEMPORAL_TLS_SERVER_CA_CERT_PATH`       | `tls: [server_root_ca_cert_file: _]` |
  | `tls.server_ca_cert_data`           | `TEMPORAL_TLS_SERVER_CA_CERT_DATA`       | `tls: [server_root_ca_cert: _]` |
  | `grpc_meta.<header>`                | `TEMPORAL_GRPC_META_<HEADER>`            | `:metadata` |
  | `codec.endpoint`                    | `TEMPORAL_CODEC_ENDPOINT`                | nothing — see below |
  | `codec.auth`                        | `TEMPORAL_CODEC_AUTH`                    | nothing — see below |

  Two more variables steer the loader itself rather than a profile field: `TEMPORAL_CONFIG_FILE`
  and `TEMPORAL_PROFILE`. Environment variables override file values, and an empty
  `TEMPORAL_GRPC_META_*` deletes a header the file set — the only way to unset one from an
  environment that has no way to remove a key.

  `grpc_meta` keys are lower-cased with every `_` turned into `-`, so `TEMPORAL_GRPC_META_MY_HEADER`
  and `grpc_meta.My_Header` both produce `"my-header"`. gRPC metadata keys are case-insensitive
  ASCII with hyphens, and environment variable names cannot contain hyphens, so the mapping has to
  exist somewhere.

  ## Whether TLS ends up on

  In order: an explicit `[tls]` table wins, `tls.disabled = true` meaning off and anything else
  meaning on. Failing that, an `api_key` implies TLS, because Temporal only accepts API keys over
  TLS. Failing that, no `:tls` option is emitted at all and `Temporal.Client.Connection` derives it
  from the target — `https://` and Temporal Cloud hostnames get TLS, everything else does not.
  That last case is why `%Temporal.EnvConfig.Profile.TLS{disabled: nil}` and a missing `tls` table
  are kept distinct all the way through.

  ## What this deliberately does not carry

  `codec.endpoint` and `codec.auth` are parsed, preserved and round-tripped, but never turned into
  connect options. They describe a remote codec *server*, and this SDK's `:payload_codecs` takes
  behaviour modules that run in-process; there is no HTTP client here to point an endpoint at. The
  TypeScript SDK has the same gap. Read them off `Profile.codec` if your application implements the
  protocol itself.

  Elixir-only connection options — `:identity`, `:retry`, `:interceptors`, `:keepalive`, `:proxy`,
  `:data_converter`, `:payload_codecs` — have no TOML keys and will not get any. The file is a
  cross-SDK contract; a key only Elixir understands would make a file that other SDKs reject or
  ignore. Merge them at the call site:

      {:ok, options} = Temporal.EnvConfig.connect_options()
      Temporal.Client.connect(Keyword.merge(options, keepalive: 30_000, retry: :default))

  ## Where this differs from the TypeScript SDK

  Four behaviours in `@temporalio/envconfig` are bugs rather than contract, and are not reproduced.
  Each is commented at its implementation site.

    1. `TEMPORAL_TLS` is assigned to the `disabled` field there, so `TEMPORAL_TLS=true` *disables*
       TLS. Here a truthy value enables it.
    2. Its `grpc_meta` key normalisation calls JS `String.replace` with a string pattern, which
       substitutes only the first `_`; `TEMPORAL_GRPC_META_MY_CUSTOM_HEADER` becomes
       `my-custom_header`. Every `_` is replaced here, matching Go, Rust and Python.
    3. `disable_host_verification` is declared and read from the environment there but is missing
       from the strict-mode allowlist and never applied. It is accepted under strict mode here and
       applied as `verify: :verify_none`.
    4. Its boolean parser accepts only exactly `"1"` and `"true"`, silently reading `TRUE`, `yes`
       or a typo as false. Parsing is case-insensitive here and an unrecognised value is an error,
       because silently coercing a TLS flag to its unsafe value is not a recoverable mistake.

  ## Options

  Accepted by `load/1`, `load_profile/1` and `connect_options/1` and their `!` variants:

    * `:profile` — profile name; overrides `TEMPORAL_PROFILE`. Not used by `load/1`, which returns
      every profile.
    * `:source` — `{:path, path} | {:data, toml_binary}`, used instead of the default locations.
    * `:disable_file` — skip file loading entirely, including `:source`.
    * `:disable_env` — skip environment reading and overriding. Setting both this and
      `:disable_file` is an error.
    * `:strict` — reject unrecognised keys in the TOML file. Table *shapes* are always checked;
      this adds unknown-key rejection.
    * `:env` — a `%{"NAME" => "value"}` map used instead of `System.get_env/0`.
    * `:os_type` — an `:os.type/0` result, for choosing the default config directory. A testing
      seam; supplying it, along with `:env`, makes loading fully deterministic.
  """

  alias Temporal.EnvConfig.{Error, Loader, Profile, TomlWriter}
  alias Temporal.EnvConfig.Profile.TLS

  @options [:profile, :source, :disable_file, :disable_env, :strict, :env, :os_type]

  @type profiles :: %{optional(String.t()) => Profile.t()}

  @doc """
  Loads every profile in the configuration file, keyed by name.

  Environment variables are not overlaid — a profile map is a picture of the file, and `TEMPORAL_*`
  overrides only make sense once a single profile has been chosen. Use `load_profile/1` for that.
  """
  @spec load(keyword()) :: {:ok, profiles()} | {:error, Error.t()}
  def load(options \\ []) do
    validate_options!(options)
    Loader.load(options)
  end

  @doc "Raising variant of `load/1`."
  @spec load!(keyword()) :: profiles()
  def load!(options \\ []), do: unwrap(load(options))

  @doc """
  Loads a single profile from the file and overlays the `TEMPORAL_*` environment on top of it.
  """
  @spec load_profile(keyword()) :: {:ok, Profile.t()} | {:error, Error.t()}
  def load_profile(options \\ []) do
    validate_options!(options)
    Loader.load_profile(options)
  end

  @doc "Raising variant of `load_profile/1`."
  @spec load_profile!(keyword()) :: Profile.t()
  def load_profile!(options \\ []), do: unwrap(load_profile(options))

  @doc """
  Loads a profile and converts it to options for `Temporal.Client.connect/1`.
  """
  @spec connect_options(keyword()) :: {:ok, keyword()} | {:error, Error.t()}
  def connect_options(options \\ []) do
    with {:ok, profile} <- load_profile(options), do: {:ok, to_connect_options(profile)}
  end

  @doc "Raising variant of `connect_options/1`."
  @spec connect_options!(keyword()) :: keyword()
  def connect_options!(options \\ []), do: unwrap(connect_options(options))

  @doc """
  Converts a profile to options for `Temporal.Client.connect/1`.

  Only keys the profile actually carries are emitted, so the result can be merged over or under
  other options without a nil-valued key overwriting a real one.
  """
  @spec to_connect_options(Profile.t()) :: keyword()
  def to_connect_options(%Profile{} = profile) do
    scalars =
      [target: profile.address, namespace: profile.namespace, api_key: profile.api_key]
      |> Enum.reject(fn {_key, value} -> is_nil(value) end)

    metadata = if profile.grpc_meta == %{}, do: [], else: [metadata: profile.grpc_meta]

    scalars ++ metadata ++ tls_option(profile)
  end

  @doc """
  Serialises profiles back to TOML.

  Useful for writing a `temporal.toml` other SDKs can read, and for tests that need to prove a
  parsed profile survives a round trip. Only the cross-SDK schema is emitted.
  """
  @spec to_toml(profiles()) :: String.t()
  def to_toml(profiles) when is_map(profiles), do: TomlWriter.encode(profiles)

  defp tls_option(%Profile{tls: nil, api_key: nil}), do: []
  defp tls_option(%Profile{tls: nil}), do: [tls: true]
  defp tls_option(%Profile{tls: %TLS{disabled: true}}), do: [tls: false]

  defp tls_option(%Profile{tls: %TLS{} = tls}) do
    options =
      cert(:client_cert, tls.client_cert) ++
        cert(:client_key, tls.client_key) ++
        cert(:server_root_ca_cert, tls.server_ca_cert) ++
        if(is_nil(tls.server_name), do: [], else: [server_name_override: tls.server_name]) ++
        if(tls.disable_host_verification == true, do: [verify: :verify_none], else: [])

    if options == [], do: [tls: true], else: [tls: options]
  end

  defp cert(_key, nil), do: []
  defp cert(:client_cert, {:path, path}), do: [client_cert_file: path]
  defp cert(:client_cert, {:data, pem}), do: [client_cert: pem]
  defp cert(:client_key, {:path, path}), do: [client_key_file: path]
  defp cert(:client_key, {:data, pem}), do: [client_key: pem]
  defp cert(:server_root_ca_cert, {:path, path}), do: [server_root_ca_cert_file: path]
  defp cert(:server_root_ca_cert, {:data, pem}), do: [server_root_ca_cert: pem]

  defp unwrap({:ok, value}), do: value
  defp unwrap({:error, %Error{} = error}), do: raise(error)

  defp validate_options!(options) do
    case Keyword.keys(options) -- @options do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "unknown option(s) #{inspect(unknown)}; expected any of #{inspect(@options)}"
    end
  end
end
