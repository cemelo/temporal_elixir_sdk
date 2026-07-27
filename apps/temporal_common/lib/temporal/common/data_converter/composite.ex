defmodule Temporal.Common.DataConverter.Composite do
  @moduledoc """
  Builds a data converter that delegates to an ordered chain of leaf converters.

  Every call site in the SDK passes a converter around as a bare module atom, so a chain has to
  compile down to one too. `use` this module to get that:

      defmodule MyApp.Converter do
        use Temporal.Common.DataConverter.Composite,
          converters: [
            Temporal.Common.DataConverter.Encoding.Null,
            Temporal.Common.DataConverter.Protobuf,
            Temporal.Common.DataConverter.Encoding.Json
          ]
      end

  `Temporal.Common.DataConverter.Standard` and
  `Temporal.Common.DataConverter.StandardWithProtobufs` are prebuilt chains.

  ## Encode: first converter that claims the value wins

  Each leaf declines a value it cannot represent by answering `{:error, reason}`, so encoding needs
  nothing beyond the existing behaviour. When no leaf claims the value the chain answers
  `{:error, {:no_converter_for_value, value, reasons}}` with every leaf's reason attached —
  otherwise a genuine `Jason.EncodeError` deep in the chain would be indistinguishable from
  "nothing wanted it".

  ## Decode: dispatch on the declared encoding, strictly

  Decoding deliberately does *not* try each leaf in turn. `ErlangTerm.from_payload/1` would happily
  run `:erlang.binary_to_term/2` over bytes belonging to another converter, so a chain routes on
  `c:Temporal.Common.DataConverter.encodings/0` instead. An encoding no member claims is an error
  (`{:error, {:unknown_payload_encoding, encoding}}`), mirroring the TypeScript SDK's
  `Unknown encoding` ValueError; guessing would be worse than failing.

  When two members claim the same encoding the earlier one wins, both for dispatch and in the
  chain's own `encodings/0`.

  ## Passthrough lives here, not in the leaves

  `Temporal.Api.Common.V1.Payload` and `Temporal.Common.RawValue` values pass through untouched.
  That check belongs to the chain rather than to each leaf: in a chain led by
  `Encoding.Null` a `%Payload{}` would be declined by `Null`, declined by `Binary`, and then
  reach `Jason.encode/1` — which does not know how to encode it. Hoisting the check makes any
  ordering correct.
  """

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.RawValue

  @encoding "encoding"

  defmacro __using__(options) do
    converters = Keyword.fetch!(options, :converters)

    quote do
      @behaviour Temporal.Common.DataConverter

      @composite_converters unquote(converters)

      @doc "The chain this converter delegates to, in order."
      @spec converters() :: [module()]
      def converters, do: @composite_converters

      @impl true
      def to_payload(value) do
        Temporal.Common.DataConverter.Composite.to_payload(@composite_converters, value)
      end

      @impl true
      def from_payload(payload) do
        Temporal.Common.DataConverter.Composite.from_payload(@composite_converters, payload)
      end

      @impl true
      def encodings do
        Temporal.Common.DataConverter.Composite.encodings(@composite_converters)
      end
    end
  end

  @doc "Encodes `value` with the first member of `converters` that claims it."
  @spec to_payload([module()], term()) :: {:ok, Payload.t()} | {:error, term()}
  def to_payload(_converters, %Payload{} = payload), do: {:ok, payload}

  def to_payload(_converters, %RawValue{data: data, metadata: metadata}) do
    {:ok, %Payload{data: data, metadata: metadata}}
  end

  def to_payload(converters, value), do: encode(converters, value, [])

  @doc "Decodes `payload` with the member of `converters` that claims its encoding."
  @spec from_payload([module()], Payload.t()) :: {:ok, term()} | {:error, term()}
  def from_payload(converters, %Payload{metadata: metadata} = payload) do
    encoding = if is_map(metadata), do: Map.get(metadata, @encoding)

    case Enum.find(converters, &(encoding in encodings_of(&1))) do
      nil -> {:error, {:unknown_payload_encoding, encoding}}
      converter -> converter.from_payload(payload)
    end
  end

  @doc "Every encoding the chain can decode, earlier members winning duplicates."
  @spec encodings([module()]) :: [String.t()]
  def encodings(converters) do
    converters |> Enum.flat_map(&encodings_of/1) |> Enum.uniq()
  end

  defp encode(_converters = [], value, reasons) do
    {:error, {:no_converter_for_value, value, Enum.reverse(reasons)}}
  end

  defp encode([converter | rest], value, reasons) do
    case converter.to_payload(value) do
      {:ok, payload} -> {:ok, payload}
      {:error, reason} -> encode(rest, value, [{converter, reason} | reasons])
    end
  end

  # Resolve members at runtime because umbrella siblings may not be compiled during `use`.
  defp encodings_of(converter) do
    if Code.ensure_loaded?(converter) and function_exported?(converter, :encodings, 0) do
      converter.encodings()
    else
      raise ArgumentError,
            "#{inspect(converter)} cannot be part of a data converter chain: it does not export " <>
              "encodings/0, so the chain cannot know which payloads to route to it"
    end
  end
end
