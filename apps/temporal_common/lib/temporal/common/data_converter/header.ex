defmodule Temporal.Common.DataConverter.Header do
  @moduledoc """
  The converter Temporal `Header` fields are written and read with, whatever the configured default.

  A Header is infrastructure metadata, not user payload. It carries trace context (`_tracer-data`)
  and interceptor metadata that has to be readable by whatever picks the Workflow up next — which
  may be a TypeScript, Go, or Java Worker, or tooling that is not a Worker at all. That is the same
  reason `Temporal.Common.Payloads.header/2` skips the payload codec chain: a reader that cannot be
  assumed to hold codec keys equally cannot be assumed to hold an Erlang term decoder.

  Under the SDK default (`Temporal.Common.DataConverter.ErlangTerm`) a header used to go on the
  wire as `binary/erlang-term`, so **no** peer could read `_tracer-data` and cross-language trace
  propagation silently stopped at the language boundary. Nothing failed; the trace simply ended.

  ## What it does

  A value JSON can represent *exactly* is written as `json/plain` (or `binary/null` for `nil`, or
  `binary/plain` for a non-UTF-8 binary — the standard cross-SDK encodings). Anything else falls
  back to `binary/erlang-term`.

  The fallback is deliberately conservative: only values that survive a JSON round trip unchanged
  take the JSON path. An atom would come back as a string and a keyword list as a list of lists, so
  those keep the native encoding — a header written by an Elixir interceptor and read by an Elixir
  interceptor still round-trips identically, which a blanket "JSON if `Jason` accepts it" rule
  would have broken. Trace context is a map of strings either way, so the case that matters for
  interop always takes the JSON path.

  Decoding accepts all four encodings, so headers written before this converter existed, and
  headers written by any peer, both read back.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.DataConverter.{Encoding, ErlangTerm}
  alias Temporal.Common.RawValue

  @impl true
  def encodings, do: ["json/plain", "binary/null", "binary/plain", "binary/erlang-term"]

  @impl true
  def to_payload(%Payload{} = payload), do: {:ok, payload}

  def to_payload(%RawValue{data: data, metadata: metadata}),
    do: {:ok, %Payload{data: data, metadata: metadata}}

  def to_payload(nil), do: Encoding.Null.to_payload(nil)

  def to_payload(value) when is_binary(value) do
    if String.valid?(value),
      do: Encoding.Json.to_payload(value),
      else: Encoding.Binary.to_payload(value)
  end

  def to_payload(value) do
    if json_native?(value),
      do: Encoding.Json.to_payload(value),
      else: ErlangTerm.to_payload(value)
  end

  @impl true
  defdelegate from_payload(payload), to: ErlangTerm

  # Booleans and nil must precede the general atom clause.
  defp json_native?(value) when is_boolean(value) or is_nil(value), do: true
  defp json_native?(value) when is_atom(value), do: false
  defp json_native?(value) when is_number(value), do: true
  defp json_native?(value) when is_binary(value), do: String.valid?(value)
  defp json_native?(value) when is_list(value), do: Enum.all?(value, &json_native?/1)
  defp json_native?(%_{}), do: false

  defp json_native?(value) when is_map(value) do
    Enum.all?(value, fn {key, entry} -> is_binary(key) and json_native?(entry) end)
  end

  defp json_native?(_value), do: false
end
