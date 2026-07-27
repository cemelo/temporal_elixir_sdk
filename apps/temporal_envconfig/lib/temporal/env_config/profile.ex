defmodule Temporal.EnvConfig.Profile do
  @moduledoc """
  One named connection profile, as it appears under `[profile.<name>]` in `temporal.toml`.

  The struct is the file's shape, not the connection's: certificate fields stay as
  `{:path, p} | {:data, pem}` rather than being read eagerly, and `tls` stays `nil` when the file
  said nothing about TLS. Both distinctions are load-bearing. A path must remain a path so that
  `Temporal.Client.Connection` can hand `:certfile` to `:ssl` and let OTP read it, and an absent
  `tls` table is not the same as `tls.disabled = false` — the first defers to the target's scheme,
  the second forces TLS on. Collapsing either at parse time would lose information that
  `Temporal.EnvConfig.to_connect_options/1` needs.

  `grpc_meta` defaults to an empty map because "no extra headers" is the overwhelmingly common
  case and an empty map composes with `Map.merge/2` without a nil check at every call site.
  """

  alias Temporal.EnvConfig.Profile.{Codec, TLS}

  defstruct [:address, :namespace, :api_key, :tls, :codec, grpc_meta: %{}]

  @type t :: %__MODULE__{
          address: String.t() | nil,
          namespace: String.t() | nil,
          api_key: String.t() | nil,
          tls: TLS.t() | nil,
          codec: Codec.t() | nil,
          grpc_meta: %{optional(String.t()) => String.t()}
        }

  defmodule TLS do
    @moduledoc """
    The `[profile.<name>.tls]` table.

    Each certificate field is `{:path, path} | {:data, pem} | nil`; the TOML file spells those as
    the sibling keys `client_cert_path` / `client_cert_data`, and setting both for one certificate
    is an error rather than a precedence rule, so that a stale `_path` left in a shared file cannot
    silently shadow the `_data` an operator just added.

    `disabled` is a tri-state: `nil` means the file did not mention TLS at all, and only then does
    `Temporal.Client.Connection` get to derive TLS from the target's scheme.
    """

    defstruct [
      :disabled,
      :server_name,
      :disable_host_verification,
      :client_cert,
      :client_key,
      :server_ca_cert
    ]

    @type source :: {:path, String.t()} | {:data, binary()}

    @type t :: %__MODULE__{
            disabled: boolean() | nil,
            server_name: String.t() | nil,
            disable_host_verification: boolean() | nil,
            client_cert: source() | nil,
            client_key: source() | nil,
            server_ca_cert: source() | nil
          }
  end

  defmodule Codec do
    @moduledoc """
    The `[profile.<name>.codec]` table: a remote payload-codec server's `endpoint` and `auth`.

    Parsed and preserved for round-tripping, but deliberately *not* mapped into connect options.
    `Temporal.Client.Connection`'s `:payload_codecs` takes behaviour modules that transform payloads
    in-process; this SDK ships no HTTP client for the remote codec-server protocol, so there is
    nothing to point an endpoint at. The TypeScript SDK has the same gap — its `toClientOptions`
    ignores `profile.codec` — and dropping the keys on parse would instead corrupt any file this
    library rewrites with `Temporal.EnvConfig.to_toml/1`.
    """

    defstruct [:endpoint, :auth]

    @type t :: %__MODULE__{endpoint: String.t() | nil, auth: String.t() | nil}
  end
end
