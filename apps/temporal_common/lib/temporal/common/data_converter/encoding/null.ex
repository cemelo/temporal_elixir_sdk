defmodule Temporal.Common.DataConverter.Encoding.Null do
  @moduledoc """
  Leaf converter for Temporal's `binary/null` encoding.

  Claims `nil` and nothing else. Meant for a `Temporal.Common.DataConverter.Composite` chain: it
  has no `Payload`/`RawValue` passthrough of its own, because the chain does that before any leaf
  sees the value.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload

  @encoding "encoding"
  @null "binary/null"

  @impl true
  def encodings, do: [@null]

  @impl true
  def to_payload(nil), do: {:ok, %Payload{metadata: %{@encoding => @null}, data: <<>>}}
  def to_payload(_value), do: {:error, :not_nil}

  @impl true
  def from_payload(%Payload{metadata: %{@encoding => @null}}), do: {:ok, nil}

  def from_payload(%Payload{metadata: metadata}) do
    {:error, {:unsupported_payload_encoding, Map.get(metadata || %{}, @encoding)}}
  end
end
