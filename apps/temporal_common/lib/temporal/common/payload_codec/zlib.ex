defmodule Temporal.Common.PayloadCodec.Zlib do
  @moduledoc "Example deterministic zlib payload codec."
  @behaviour Temporal.Common.PayloadCodec

  alias Temporal.Api.Common.V1.Payload

  @impl true
  def encode(payloads, _context) do
    {:ok,
     Enum.map(payloads, fn %Payload{} = payload ->
       original = Protobuf.encode(payload)

       %Payload{
         metadata: %{
           "encoding" => "binary/zlib",
           "messageType" => "temporal.api.common.v1.Payload"
         },
         data: :zlib.compress(original)
       }
     end)}
  rescue
    error -> {:error, error}
  end

  @impl true
  def decode(payloads, _context) do
    {:ok,
     Enum.map(payloads, fn
       %Payload{metadata: %{"encoding" => "binary/zlib"}, data: data} ->
         data |> :zlib.uncompress() |> Temporal.Api.Common.V1.Payload.decode()

       payload ->
         payload
     end)}
  rescue
    error -> {:error, error}
  end
end
