defmodule Temporal.Common.DataConverter.ErlangTerm do
  @moduledoc """
  The native Elixir payload converter and SDK default.

  Values are encoded with the Erlang External Term Format, preserving atoms, tuples, structs,
  binaries, and non-string map keys. These payloads are BEAM-specific; configure
  `Temporal.Common.DataConverter.JSON` for Workflows that exchange payloads with other SDKs.

  Raw protobuf payloads and `Temporal.Common.RawValue` values pass through unchanged. Decoding also
  accepts the standard JSON, binary, and null encodings, which makes migrations from the JSON
  converter possible without rewriting Workflow histories.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.RawValue

  @encoding "encoding"
  @erlang_term_encoding "binary/erlang-term"

  # JSON-family decoding is a migration affordance, not ownership in a composite chain.
  @impl true
  def encodings, do: [@erlang_term_encoding]

  @impl true
  def to_payload(%Payload{} = payload), do: {:ok, payload}

  def to_payload(%RawValue{data: data, metadata: metadata}) do
    {:ok, %Payload{data: data, metadata: metadata}}
  end

  def to_payload(value) do
    {:ok,
     %Payload{
       metadata: %{@encoding => @erlang_term_encoding},
       data: :erlang.term_to_binary(value, [:compressed, {:minor_version, 2}])
     }}
  end

  @impl true
  def from_payload(%Payload{metadata: %{@encoding => @erlang_term_encoding}, data: data}) do
    {:ok, :erlang.binary_to_term(data, [:safe])}
  rescue
    error -> {:error, error}
  end

  def from_payload(payload), do: Temporal.Common.DataConverter.JSON.from_payload(payload)
end
