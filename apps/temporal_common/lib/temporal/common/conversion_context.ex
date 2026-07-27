defmodule Temporal.Common.ConversionContext do
  @moduledoc """
  Applies a data converter and optional payload codec chain.

  A conversion context may be a legacy data-converter module or any map or struct exposing
  `:data_converter` and `:payload_codecs` fields.
  """

  alias Temporal.Api.Common.V1.Payloads
  alias Temporal.Common.{DataConverter, PayloadCodec, SerializationContext}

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

    %Payloads{payloads: payloads}
  end

  @spec decode(t(), nil | Payloads.t()) :: [term()]
  def decode(_context, nil), do: []

  def decode(context, %Payloads{payloads: payloads}) do
    data_converter = data_converter(context)
    payload_codecs = payload_codecs(context)

    {:ok, payloads} =
      PayloadCodec.decode(payload_codecs, payloads, serialization_context(context))

    DataConverter.decode(data_converter, %Payloads{payloads: payloads})
  end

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
