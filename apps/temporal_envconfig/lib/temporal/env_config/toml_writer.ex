defmodule Temporal.EnvConfig.TomlWriter do
  @moduledoc false

  alias Temporal.EnvConfig.Profile
  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  @bare_key ~r/\A[A-Za-z0-9_-]+\z/

  @spec encode(%{optional(String.t()) => Profile.t()}) :: String.t()
  def encode(profiles) do
    profiles
    |> Enum.sort_by(fn {name, _profile} -> name end)
    |> Enum.map(&profile/1)
    |> Enum.intersperse("\n")
    |> IO.chardata_to_string()
  end

  defp profile({name, %Profile{} = profile}) do
    header = "profile." <> key(name)

    [
      "[#{header}]\n",
      scalar("address", profile.address),
      scalar("namespace", profile.namespace),
      scalar("api_key", profile.api_key),
      tls(header, profile.tls),
      codec(header, profile.codec),
      grpc_meta(header, profile.grpc_meta)
    ]
  end

  defp tls(_header, nil), do: []

  defp tls(header, %TLS{} = tls) do
    [
      "\n[#{header}.tls]\n",
      boolean("disabled", tls.disabled),
      boolean("disable_host_verification", tls.disable_host_verification),
      scalar("server_name", tls.server_name),
      source("client_cert", tls.client_cert),
      source("client_key", tls.client_key),
      source("server_ca_cert", tls.server_ca_cert)
    ]
  end

  defp codec(_header, nil), do: []

  defp codec(header, %Codec{} = codec) do
    [
      "\n[#{header}.codec]\n",
      scalar("endpoint", codec.endpoint),
      scalar("auth", codec.auth)
    ]
  end

  defp grpc_meta(_header, empty) when empty == %{}, do: []

  defp grpc_meta(header, meta) do
    entries =
      meta
      |> Enum.sort_by(fn {name, _value} -> name end)
      |> Enum.map(fn {name, value} -> [key(name), " = ", basic_string(value), "\n"] end)

    ["\n[#{header}.grpc_meta]\n", entries]
  end

  defp source(_field, nil), do: []
  defp source(field, {:path, path}), do: scalar("#{field}_path", path)
  defp source(field, {:data, data}), do: scalar("#{field}_data", data)

  defp scalar(_name, nil), do: []
  defp scalar(name, value), do: [name, " = ", basic_string(value), "\n"]

  defp boolean(_name, nil), do: []
  defp boolean(name, value), do: [name, " = ", to_string(value), "\n"]

  defp key(name) do
    if Regex.match?(@bare_key, name),
      do: name,
      else: IO.chardata_to_string(basic_string(name))
  end

  defp basic_string(value) when is_binary(value), do: [?", escape(value, []), ?"]

  defp escape(<<>>, acc), do: Enum.reverse(acc)
  defp escape(<<?\\, rest::binary>>, acc), do: escape(rest, ["\\\\" | acc])
  defp escape(<<?", rest::binary>>, acc), do: escape(rest, ["\\\"" | acc])
  defp escape(<<?\b, rest::binary>>, acc), do: escape(rest, ["\\b" | acc])
  defp escape(<<?\t, rest::binary>>, acc), do: escape(rest, ["\\t" | acc])
  defp escape(<<?\n, rest::binary>>, acc), do: escape(rest, ["\\n" | acc])
  defp escape(<<?\f, rest::binary>>, acc), do: escape(rest, ["\\f" | acc])
  defp escape(<<?\r, rest::binary>>, acc), do: escape(rest, ["\\r" | acc])

  defp escape(<<char::utf8, rest::binary>>, acc) when char < 0x20 or char == 0x7F do
    escaped =
      "\\u" <> (char |> Integer.to_string(16) |> String.upcase() |> String.pad_leading(4, "0"))

    escape(rest, [escaped | acc])
  end

  defp escape(<<char::utf8, rest::binary>>, acc), do: escape(rest, [<<char::utf8>> | acc])

  defp escape(<<byte, _rest::binary>>, _acc) do
    raise ArgumentError,
          "TOML strings must be valid UTF-8; encountered byte #{inspect(byte)}"
  end
end
