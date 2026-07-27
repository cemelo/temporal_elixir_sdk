defmodule Temporal.Common.DataConverter.Encoding.Binary do
  @moduledoc """
  Leaf converter for Temporal's `binary/plain` encoding.

  Claims a binary that is **not** valid UTF-8. The TypeScript SDK's equivalent claims any
  `Uint8Array`, but the BEAM has no separate byte-array type: a valid-UTF-8 binary is an Elixir
  `String`, and encoding it as opaque bytes would make it come back as bytes in every other SDK
  instead of as a string. Deferring UTF-8 binaries to the JSON leaf is what makes them round-trip
  as strings, and it is exactly what `Temporal.Common.DataConverter.JSON` already does.

  Meant for a `Temporal.Common.DataConverter.Composite` chain, which handles `Payload` and
  `RawValue` passthrough before any leaf sees the value.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload

  @encoding "encoding"
  @plain "binary/plain"

  @impl true
  def encodings, do: [@plain]

  @impl true
  def to_payload(value) when is_binary(value) do
    if String.valid?(value) do
      {:error, :utf8_binary_is_a_string}
    else
      {:ok, %Payload{metadata: %{@encoding => @plain}, data: value}}
    end
  end

  def to_payload(_value), do: {:error, :not_a_binary}

  @impl true
  def from_payload(%Payload{metadata: %{@encoding => @plain}, data: data}), do: {:ok, data}

  def from_payload(%Payload{metadata: metadata}) do
    {:error, {:unsupported_payload_encoding, Map.get(metadata || %{}, @encoding)}}
  end
end
