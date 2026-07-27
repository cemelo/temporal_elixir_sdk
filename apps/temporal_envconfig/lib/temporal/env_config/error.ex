defmodule Temporal.EnvConfig.Error do
  @moduledoc """
  Raised — or returned as `{:error, %Error{}}` — when a configuration source cannot be honoured.

  Every failure carries a machine-readable `:reason` alongside the human message. Configuration
  loading sits at process start, where the caller is usually a supervisor or a release script that
  has to decide *what* went wrong: a mistyped profile name is an operator error to report, whereas
  a syntax error in a shared `temporal.toml` may warrant falling back to environment variables.
  Pattern-matching a message string to tell those apart is not something a caller should have to do.

  ## Reasons

    * `:invalid_toml` — the file or `{:data, _}` source is not valid TOML.
    * `:unrecognized_keys` — strict mode found keys outside the cross-SDK schema.
    * `:not_a_table` — `profile`, a profile, its `tls`, or its `codec` is not a TOML table.
    * `:profile_not_found` — an explicitly named profile is absent from the file.
    * `:conflicting_cert_source` — both `*_path` and `*_data` were given for one certificate.
    * `:invalid_boolean` — a `TEMPORAL_*` flag held something that is not a boolean.
    * `:invalid_value` — a TOML value had the wrong type for its key.
    * `:file_read_error` — the file exists but could not be read. A *missing* file is never an
      error; it simply means "no configuration file", per the cross-SDK contract.
    * `:sources_disabled` — both `:disable_file` and `:disable_env` were set, leaving nothing to
      load from.
  """

  defexception [:message, :reason]

  @type reason ::
          :invalid_toml
          | :unrecognized_keys
          | :not_a_table
          | :profile_not_found
          | :conflicting_cert_source
          | :invalid_boolean
          | :invalid_value
          | :file_read_error
          | :sources_disabled

  @type t :: %__MODULE__{message: String.t(), reason: reason()}

  @doc false
  @spec new(reason(), String.t()) :: t()
  def new(reason, message), do: %__MODULE__{reason: reason, message: message}
end
