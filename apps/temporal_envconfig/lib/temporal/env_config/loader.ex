defmodule Temporal.EnvConfig.Loader do
  @moduledoc false

  alias Temporal.EnvConfig.{Error, Profile}
  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  @default_profile "default"
  @default_file "temporal.toml"
  @grpc_meta_prefix "TEMPORAL_GRPC_META_"

  @allowed_top_level ~w(profile)
  @allowed_profile ~w(address namespace api_key tls codec grpc_meta)
  @allowed_tls ~w(disabled client_cert_path client_cert_data client_key_path client_key_data
                  server_ca_cert_path server_ca_cert_data server_name disable_host_verification)
  @allowed_codec ~w(endpoint auth)

  @spec load(keyword()) :: {:ok, %{optional(String.t()) => Profile.t()}} | {:error, Error.t()}
  def load(options) do
    with {:ok, raw_profiles} <- raw_profiles(options) do
      Enum.reduce_while(raw_profiles, {:ok, %{}}, fn {name, raw}, {:ok, acc} ->
        case to_profile(name, raw) do
          {:ok, profile} -> {:cont, {:ok, Map.put(acc, name, profile)}}
          {:error, _} = error -> {:halt, error}
        end
      end)
    end
  end

  @spec load_profile(keyword()) :: {:ok, Profile.t()} | {:error, Error.t()}
  def load_profile(options) do
    env = env(options)
    disable_file = Keyword.get(options, :disable_file, false)
    disable_env = Keyword.get(options, :disable_env, false)

    if disable_file and disable_env do
      {:error,
       Error.new(
         :sources_disabled,
         "cannot disable both :disable_file and :disable_env — there would be nothing to load"
       )}
    else
      with {:ok, raw_profiles} <- raw_profiles(options),
           {:ok, name, raw} <- select_profile(raw_profiles, options, env, disable_file),
           {:ok, raw} <- maybe_apply_env(raw, env, disable_env) do
        to_profile(name, raw)
      end
    end
  end

  defp select_profile(_raw_profiles, options, env, true) do
    requested =
      presence(Keyword.get(options, :profile)) || presence(Map.get(env, "TEMPORAL_PROFILE"))

    {:ok, requested || @default_profile, %{}}
  end

  defp select_profile(raw_profiles, options, env, _disable_file) do
    requested =
      presence(Keyword.get(options, :profile)) || presence(Map.get(env, "TEMPORAL_PROFILE"))

    name = requested || @default_profile

    case Map.fetch(raw_profiles, name) do
      {:ok, raw} ->
        {:ok, name, raw}

      :error when is_nil(requested) ->
        {:ok, name, %{}}

      :error ->
        {:error,
         Error.new(:profile_not_found, "profile #{inspect(name)} not found in config data")}
    end
  end

  defp raw_profiles(options) do
    with {:ok, data} <- config_data(options) do
      case data do
        nil -> {:ok, %{}}
        data -> parse(data, Keyword.get(options, :strict, false))
      end
    end
  end

  defp config_data(options) do
    cond do
      Keyword.get(options, :disable_file, false) ->
        {:ok, nil}

      source = Keyword.get(options, :source) ->
        read_source(source)

      true ->
        case fallback_path(options) do
          nil -> {:ok, nil}
          path -> read_file(path)
        end
    end
  end

  defp read_source({:data, data}) when is_binary(data), do: {:ok, data}
  defp read_source({:path, path}) when is_binary(path), do: read_file(path)

  defp read_source(other) do
    raise ArgumentError,
          ":source must be {:path, path} or {:data, binary}, got: #{inspect(other)}"
  end

  defp read_file(path) do
    case File.read(path) do
      {:ok, data} ->
        {:ok, data}

      {:error, :enoent} ->
        {:ok, nil}

      {:error, reason} ->
        {:error,
         Error.new(
           :file_read_error,
           "could not read config file #{inspect(path)}: #{:file.format_error(reason)}"
         )}
    end
  end

  defp fallback_path(options) do
    env = env(options)

    case presence(Map.get(env, "TEMPORAL_CONFIG_FILE")) do
      nil ->
        case config_dir(env, Keyword.get_lazy(options, :os_type, &:os.type/0)) do
          nil -> nil
          dir -> Path.join([dir, "temporalio", @default_file])
        end

      path ->
        path
    end
  end

  defp config_dir(env, {:win32, _}), do: presence(Map.get(env, "APPDATA"))

  defp config_dir(env, {:unix, :darwin}) do
    with home when is_binary(home) <- presence(Map.get(env, "HOME")) do
      Path.join([home, "Library", "Application Support"])
    end
  end

  defp config_dir(env, _other) do
    case presence(Map.get(env, "XDG_CONFIG_HOME")) do
      nil ->
        with home when is_binary(home) <- presence(Map.get(env, "HOME")) do
          Path.join(home, ".config")
        end

      dir ->
        if Path.type(dir) == :absolute, do: dir, else: nil
    end
  end

  defp parse(data, strict?) do
    case Toml.decode(data) do
      {:ok, document} ->
        with :ok <-
               if(strict?, do: unknown_keys(document, @allowed_top_level, "top level"), else: :ok) do
          shape_profiles(Map.get(document, "profile", %{}), strict?)
        end

      {:error, {:invalid_toml, message}} ->
        {:error, Error.new(:invalid_toml, "invalid TOML: " <> to_string(message))}

      {:error, reason} ->
        {:error, Error.new(:invalid_toml, "invalid TOML: " <> to_string(inspect(reason)))}
    end
  end

  defp shape_profiles(profiles, _strict?) when not is_map(profiles) do
    {:error, Error.new(:not_a_table, "profile must be a table, got: #{inspect(profiles)}")}
  end

  defp shape_profiles(profiles, strict?) do
    Enum.reduce_while(profiles, {:ok, %{}}, fn {name, raw}, {:ok, acc} ->
      case shape_profile(name, raw, strict?) do
        {:ok, shaped} -> {:cont, {:ok, Map.put(acc, name, shaped)}}
        {:error, _} = error -> {:halt, error}
      end
    end)
  end

  defp shape_profile(name, raw, _strict?) when not is_map(raw) do
    {:error, Error.new(:not_a_table, "profile.#{name} must be a table, got: #{inspect(raw)}")}
  end

  defp shape_profile(name, raw, strict?) do
    with :ok <- strict_keys(raw, @allowed_profile, "profile.#{name}", strict?),
         {:ok, tls} <- shape_table(raw, "tls", @allowed_tls, "profile.#{name}.tls", strict?),
         {:ok, codec} <-
           shape_table(raw, "codec", @allowed_codec, "profile.#{name}.codec", strict?),
         {:ok, grpc_meta} <- shape_grpc_meta(name, Map.get(raw, "grpc_meta")) do
      {:ok,
       raw
       |> put_unless_nil("tls", tls)
       |> put_unless_nil("codec", codec)
       |> put_unless_nil("grpc_meta", grpc_meta)}
    end
  end

  defp shape_table(raw, key, allowed, path, strict?) do
    case Map.get(raw, key) do
      nil ->
        {:ok, nil}

      table when is_map(table) ->
        with :ok <- strict_keys(table, allowed, path, strict?), do: {:ok, table}

      other ->
        {:error, Error.new(:not_a_table, "#{path} must be a table, got: #{inspect(other)}")}
    end
  end

  defp shape_grpc_meta(_name, nil), do: {:ok, nil}

  defp shape_grpc_meta(name, table) when is_map(table) do
    Enum.reduce_while(table, {:ok, %{}}, fn {key, value}, {:ok, acc} ->
      if is_binary(value) do
        {:cont, {:ok, Map.put(acc, normalize_grpc_meta_key(key), value)}}
      else
        {:halt,
         {:error,
          Error.new(
            :invalid_value,
            "profile.#{name}.grpc_meta.#{key} must be a string, got: #{inspect(value)}"
          )}}
      end
    end)
  end

  defp shape_grpc_meta(name, other) do
    {:error,
     Error.new(:not_a_table, "profile.#{name}.grpc_meta must be a table, got: #{inspect(other)}")}
  end

  defp strict_keys(_table, _allowed, _path, false), do: :ok
  defp strict_keys(table, allowed, path, true), do: unknown_keys(table, allowed, path)

  defp unknown_keys(table, allowed, path) do
    case table |> Map.keys() |> Enum.reject(&(&1 in allowed)) |> Enum.sort() do
      [] ->
        :ok

      unknown ->
        {:error,
         Error.new(
           :unrecognized_keys,
           "unrecognized key(s) in #{path}: #{Enum.join(unknown, ", ")}"
         )}
    end
  end

  @doc false
  @spec normalize_grpc_meta_key(String.t()) :: String.t()
  def normalize_grpc_meta_key(key) do
    key |> String.downcase() |> String.replace("_", "-")
  end

  defp maybe_apply_env(raw, _env, true), do: {:ok, raw}

  defp maybe_apply_env(raw, env, _disable_env) do
    with {:ok, tls} <- env_tls(Map.get(raw, "tls"), env) do
      raw =
        raw
        |> put_unless_nil("address", presence(Map.get(env, "TEMPORAL_ADDRESS")))
        |> put_unless_nil("namespace", presence(Map.get(env, "TEMPORAL_NAMESPACE")))
        |> put_unless_nil("api_key", presence(Map.get(env, "TEMPORAL_API_KEY")))
        |> put_unless_nil("tls", tls)
        |> put_unless_nil("codec", env_codec(Map.get(raw, "codec"), env))
        |> put_unless_nil("grpc_meta", env_grpc_meta(Map.get(raw, "grpc_meta"), env))

      {:ok, raw}
    end
  end

  defp env_tls(existing, env) do
    with {:ok, enabled} <- env_bool(env, "TEMPORAL_TLS"),
         {:ok, disable_host_verification} <-
           env_bool(env, "TEMPORAL_TLS_DISABLE_HOST_VERIFICATION") do
      disabled = if is_nil(enabled), do: nil, else: not enabled

      overlay =
        %{}
        |> put_unless_nil("disabled", disabled)
        |> put_unless_nil("disable_host_verification", disable_host_verification)
        |> put_unless_nil("server_name", presence(Map.get(env, "TEMPORAL_TLS_SERVER_NAME")))
        |> put_unless_nil(
          "client_cert_path",
          presence(Map.get(env, "TEMPORAL_TLS_CLIENT_CERT_PATH"))
        )
        |> put_unless_nil(
          "client_cert_data",
          presence(Map.get(env, "TEMPORAL_TLS_CLIENT_CERT_DATA"))
        )
        |> put_unless_nil(
          "client_key_path",
          presence(Map.get(env, "TEMPORAL_TLS_CLIENT_KEY_PATH"))
        )
        |> put_unless_nil(
          "client_key_data",
          presence(Map.get(env, "TEMPORAL_TLS_CLIENT_KEY_DATA"))
        )
        |> put_unless_nil(
          "server_ca_cert_path",
          presence(Map.get(env, "TEMPORAL_TLS_SERVER_CA_CERT_PATH"))
        )
        |> put_unless_nil(
          "server_ca_cert_data",
          presence(Map.get(env, "TEMPORAL_TLS_SERVER_CA_CERT_DATA"))
        )

      if map_size(overlay) > 0,
        do: {:ok, Map.merge(existing || %{}, overlay)},
        else: {:ok, existing}
    end
  end

  defp env_codec(existing, env) do
    overlay =
      %{}
      |> put_unless_nil("endpoint", presence(Map.get(env, "TEMPORAL_CODEC_ENDPOINT")))
      |> put_unless_nil("auth", presence(Map.get(env, "TEMPORAL_CODEC_AUTH")))

    if map_size(overlay) > 0, do: Map.merge(existing || %{}, overlay), else: existing
  end

  defp env_grpc_meta(existing, env) do
    env
    |> Enum.filter(fn {key, _} -> String.starts_with?(key, @grpc_meta_prefix) end)
    |> Enum.sort()
    |> Enum.reduce(existing, fn {key, value}, acc ->
      header =
        key |> String.replace_prefix(@grpc_meta_prefix, "") |> normalize_grpc_meta_key()

      case {acc, presence(value)} do
        {nil, nil} -> nil
        {acc, nil} -> Map.delete(acc || %{}, header)
        {acc, value} -> Map.put(acc || %{}, header, value)
      end
    end)
  end

  @truthy ~w(1 t true y yes on)
  @falsy ~w(0 f false n no off)

  defp env_bool(env, name) do
    case presence(Map.get(env, name)) do
      nil ->
        {:ok, nil}

      value ->
        case value |> String.trim() |> String.downcase() do
          truthy when truthy in @truthy ->
            {:ok, true}

          falsy when falsy in @falsy ->
            {:ok, false}

          _other ->
            {:error,
             Error.new(
               :invalid_boolean,
               "#{name} must be a boolean (#{Enum.join(@truthy, "/")} or " <>
                 "#{Enum.join(@falsy, "/")}), got: #{inspect(value)}"
             )}
        end
    end
  end

  defp to_profile(name, raw) do
    with {:ok, address} <- string_field(raw, "address", "profile.#{name}.address"),
         {:ok, namespace} <- string_field(raw, "namespace", "profile.#{name}.namespace"),
         {:ok, api_key} <- string_field(raw, "api_key", "profile.#{name}.api_key"),
         {:ok, tls} <- to_tls(name, Map.get(raw, "tls")),
         {:ok, codec} <- to_codec(name, Map.get(raw, "codec")) do
      {:ok,
       %Profile{
         address: address,
         namespace: namespace,
         api_key: api_key,
         tls: tls,
         codec: codec,
         grpc_meta: Map.get(raw, "grpc_meta") || %{}
       }}
    end
  end

  defp to_tls(_name, nil), do: {:ok, nil}

  defp to_tls(name, raw) do
    path = "profile.#{name}.tls"

    with {:ok, disabled} <- bool_field(raw, "disabled", "#{path}.disabled"),
         {:ok, no_verify} <-
           bool_field(raw, "disable_host_verification", "#{path}.disable_host_verification"),
         {:ok, server_name} <- string_field(raw, "server_name", "#{path}.server_name"),
         {:ok, client_cert} <- to_source(raw, "client_cert", path),
         {:ok, client_key} <- to_source(raw, "client_key", path),
         {:ok, server_ca_cert} <- to_source(raw, "server_ca_cert", path) do
      {:ok,
       %TLS{
         disabled: disabled,
         server_name: server_name,
         disable_host_verification: no_verify,
         client_cert: client_cert,
         client_key: client_key,
         server_ca_cert: server_ca_cert
       }}
    end
  end

  defp to_codec(_name, nil), do: {:ok, nil}

  defp to_codec(name, raw) do
    path = "profile.#{name}.codec"

    with {:ok, endpoint} <- string_field(raw, "endpoint", "#{path}.endpoint"),
         {:ok, auth} <- string_field(raw, "auth", "#{path}.auth") do
      {:ok, %Codec{endpoint: endpoint, auth: auth}}
    end
  end

  defp to_source(raw, field, path) do
    with {:ok, file} <- string_field(raw, "#{field}_path", "#{path}.#{field}_path"),
         {:ok, data} <- string_field(raw, "#{field}_data", "#{path}.#{field}_data") do
      case {file, data} do
        {nil, nil} ->
          {:ok, nil}

        {nil, data} ->
          {:ok, {:data, data}}

        {file, nil} ->
          {:ok, {:path, file}}

        {_file, _data} ->
          {:error,
           Error.new(
             :conflicting_cert_source,
             "cannot specify both #{path}.#{field}_path and #{path}.#{field}_data"
           )}
      end
    end
  end

  defp string_field(raw, key, path) do
    case Map.get(raw, key) do
      nil ->
        {:ok, nil}

      value when is_binary(value) ->
        {:ok, value}

      other ->
        {:error, Error.new(:invalid_value, "#{path} must be a string, got: #{inspect(other)}")}
    end
  end

  defp bool_field(raw, key, path) do
    case Map.get(raw, key) do
      nil ->
        {:ok, nil}

      value when is_boolean(value) ->
        {:ok, value}

      other ->
        {:error, Error.new(:invalid_value, "#{path} must be a boolean, got: #{inspect(other)}")}
    end
  end

  defp env(options) do
    case Keyword.get(options, :env) do
      nil -> System.get_env()
      env when is_map(env) -> env
      other -> raise ArgumentError, ":env must be a map of strings, got: #{inspect(other)}"
    end
  end

  defp put_unless_nil(map, _key, nil), do: map
  defp put_unless_nil(map, key, value), do: Map.put(map, key, value)

  defp presence(nil), do: nil
  defp presence(""), do: nil
  defp presence(value), do: value
end
