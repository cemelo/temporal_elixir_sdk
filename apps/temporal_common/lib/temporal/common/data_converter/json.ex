defmodule Temporal.Common.DataConverter.JSON do
  @moduledoc """
  Cross-SDK payload converter using Temporal's standard JSON, binary, and null encodings.

  This converter is intentionally opt-in because JSON cannot preserve all native Elixir values.
  """

  @behaviour Temporal.Common.DataConverter

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.RawValue

  @encoding "encoding"

  # ETF decoding is a migration affordance, not ownership in a composite chain.
  @impl true
  def encodings, do: ["json/plain", "binary/null", "binary/plain"]

  @impl true
  def to_payload(%Payload{} = payload), do: {:ok, payload}

  def to_payload(%RawValue{data: data, metadata: metadata}) do
    {:ok, %Payload{data: data, metadata: metadata}}
  end

  def to_payload(nil), do: {:ok, %Payload{metadata: %{@encoding => "binary/null"}, data: <<>>}}

  def to_payload(value) when is_binary(value) do
    if String.valid?(value) do
      {:ok, json} = Jason.encode(value)
      {:ok, %Payload{metadata: %{@encoding => "json/plain"}, data: json}}
    else
      {:ok, %Payload{metadata: %{@encoding => "binary/plain"}, data: value}}
    end
  end

  def to_payload(value) do
    with {:ok, json} <- Jason.encode(value) do
      {:ok, %Payload{metadata: %{@encoding => "json/plain"}, data: json}}
    end
  end

  @impl true
  def from_payload(%Payload{metadata: metadata, data: data}) do
    case Map.get(metadata, @encoding) do
      "binary/null" ->
        {:ok, nil}

      "binary/plain" ->
        {:ok, data}

      "json/plain" ->
        Jason.decode(data)

      "binary/erlang-term" ->
        try do
          {:ok, :erlang.binary_to_term(data, [:safe])}
        rescue
          error -> {:error, error}
        end

      encoding ->
        {:error, {:unsupported_payload_encoding, encoding}}
    end
  end
end
