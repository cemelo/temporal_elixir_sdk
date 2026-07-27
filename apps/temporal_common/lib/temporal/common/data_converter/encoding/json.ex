defmodule Temporal.Common.DataConverter.Encoding.Json do
  @moduledoc """
  Leaf converter for Temporal's `json/plain` encoding.

  Claims any value `Jason.encode/1` accepts, and declines the rest — an unencodable value is a
  `{:error, _}` from Jason rather than a raise, so a chain can carry on to the next member and
  report every reason if none of them claims it.

  Meant for a `Temporal.Common.DataConverter.Composite` chain, which handles `Payload` and
  `RawValue` passthrough before any leaf sees the value. Note this is a leaf, not the standalone
  `Temporal.Common.DataConverter.JSON` converter: that one also owns `binary/null` and
  `binary/plain`.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload

  @encoding "encoding"
  @json "json/plain"

  @impl true
  def encodings, do: [@json]

  @impl true
  def to_payload(value) do
    case Jason.encode(value) do
      {:ok, json} -> {:ok, %Payload{metadata: %{@encoding => @json}, data: json}}
      {:error, error} -> {:error, {:json_encode_error, error}}
    end
  end

  @impl true
  def from_payload(%Payload{metadata: %{@encoding => @json}, data: data}), do: Jason.decode(data)

  def from_payload(%Payload{metadata: metadata}) do
    {:error, {:unsupported_payload_encoding, Map.get(metadata || %{}, @encoding)}}
  end
end
