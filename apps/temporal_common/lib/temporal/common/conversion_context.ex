defmodule Temporal.Common.ConversionContext do
  @moduledoc """
  Applies a data converter and optional payload codec chain.

  A conversion context may be a legacy data-converter module or any map or struct exposing
  `:data_converter` and `:payload_codecs` fields. A context that also carries
  `:external_storage` has large payloads stored through it after encoding and retrieved before
  decoding; see `Temporal.Common.ExternalStorage`.
  """

  alias Temporal.Api.Common.V1.Payloads
  alias Temporal.Common.{DataConverter, ExternalStorage, PayloadCodec, SerializationContext}

  @type t ::
          module()
          | %{
              required(:data_converter) => module(),
              required(:payload_codecs) => [module()]
            }

  @spec encode(t(), [term()]) :: Payloads.t()
  def encode(context, values) do
    data_converter = data_converter(context)
    payload_codecs = payload_codecs(context)
    %Payloads{payloads: payloads} = DataConverter.encode(data_converter, values)

    {:ok, payloads} =
      PayloadCodec.encode(payload_codecs, payloads, serialization_context(context))

    payloads =
      ExternalStorage.store(
        ExternalStorage.from_context(context),
        payloads,
        serialization_context(context)
      )

    %Payloads{payloads: payloads}
  end

  @spec decode(t(), nil | Payloads.t()) :: [term()]
  def decode(_context, nil), do: []

  def decode(context, %Payloads{payloads: payloads}) do
    data_converter = data_converter(context)
    payload_codecs = payload_codecs(context)
    payloads = ExternalStorage.retrieve(ExternalStorage.from_context(context), payloads)

    {:ok, payloads} =
      PayloadCodec.decode(payload_codecs, payloads, serialization_context(context))

    DataConverter.decode(data_converter, %Payloads{payloads: payloads})
  end

  @doc """
  Whether `context` opted in to running the payload codec chain over headers.

  Off unless the context carries `codec_headers: true`, which a Worker sets from its
  `:codec_headers` option. See `Temporal.Common.Payloads.header/2`.
  """
  @spec codec_headers?(t()) :: boolean()
  def codec_headers?(%{codec_headers: true}), do: true
  def codec_headers?(_context), do: false

  @doc """
  Runs already-converted payloads through the codec chain with this context's serialization
  context, in the given direction. Returns `{:ok, payloads}` or the codec's error.
  """
  @spec codec(t(), :encode | :decode, [Temporal.Api.Common.V1.Payload.t()]) ::
          {:ok, [Temporal.Api.Common.V1.Payload.t()]} | {:error, term()}
  def codec(context, :encode, payloads),
    do: PayloadCodec.encode(payload_codecs(context), payloads, serialization_context(context))

  def codec(context, :decode, payloads),
    do: PayloadCodec.decode(payload_codecs(context), payloads, serialization_context(context))

  @doc "The data converter `context` carries."
  @spec data_converter(t()) :: module()
  def data_converter(%{data_converter: data_converter}), do: data_converter
  def data_converter(module) when is_atom(module), do: module

  @doc "The payload codec chain `context` carries, or `[]` for a bare converter module."
  @spec payload_codecs(t()) :: [module()]
  def payload_codecs(%{payload_codecs: payload_codecs}), do: payload_codecs
  def payload_codecs(module) when is_atom(module), do: []

  defp serialization_context(context) do
    base =
      case context do
        %{serialization_context: %SerializationContext{} = serialization_context} ->
          serialization_context

        _ ->
          SerializationContext.empty()
      end

    case context do
      %{namespace: namespace} when is_binary(namespace) -> %{base | namespace: namespace}
      _ -> base
    end
  end
end
