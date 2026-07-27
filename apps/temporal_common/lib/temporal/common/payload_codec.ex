defmodule Temporal.Common.PayloadCodec do
  @moduledoc """
  Optional binary transformation applied after payload conversion.

  Codecs are useful for compression and encryption. Unlike a data converter, a codec receives
  already encoded payloads and must preserve enough metadata to reverse the transformation.

  Both callbacks receive a `Temporal.Common.SerializationContext` describing what is being
  converted — Namespace, Workflow, Activity — so a codec can select a key or a strategy per
  tenant. The context is always a struct; fields the call site could not determine are `nil`.

      defmodule MyCodec do
        @behaviour Temporal.Common.PayloadCodec

        @impl true
        def encode(payloads, %{namespace: namespace}) do
          {:ok, Enum.map(payloads, &encrypt(&1, key_for(namespace)))}
        end

        @impl true
        def decode(payloads, %{namespace: namespace}) do
          {:ok, Enum.map(payloads, &decrypt(&1, key_for(namespace)))}
        end
      end

  Codecs encode in list order and decode in reverse, so a chain composes like nested wrappers.
  """

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.SerializationContext

  @callback encode([Payload.t()], SerializationContext.t()) ::
              {:ok, [Payload.t()]} | {:error, term()}
  @callback decode([Payload.t()], SerializationContext.t()) ::
              {:ok, [Payload.t()]} | {:error, term()}

  @spec encode([module()], [Payload.t()], SerializationContext.t()) ::
          {:ok, [Payload.t()]} | {:error, term()}
  def encode(codecs, payloads, %SerializationContext{} = context) do
    Enum.reduce_while(codecs, {:ok, payloads}, fn codec, {:ok, current} ->
      case codec.encode(current, context) do
        {:ok, encoded} -> {:cont, {:ok, encoded}}
        error -> {:halt, error}
      end
    end)
  end

  @spec decode([module()], [Payload.t()], SerializationContext.t()) ::
          {:ok, [Payload.t()]} | {:error, term()}
  def decode(codecs, payloads, %SerializationContext{} = context) do
    codecs
    |> Enum.reverse()
    |> Enum.reduce_while({:ok, payloads}, fn codec, {:ok, current} ->
      case codec.decode(current, context) do
        {:ok, decoded} -> {:cont, {:ok, decoded}}
        error -> {:halt, error}
      end
    end)
  end
end
