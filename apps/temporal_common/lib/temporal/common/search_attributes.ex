defmodule Temporal.Common.SearchAttributes do
  @moduledoc """
  Typed Temporal search attributes.

  Search attributes are the server's *index*, not user payload. They are always JSON-encoded and
  never run through the payload codec chain — the server has to read and index them, and it holds
  no codec key. That is why nothing here takes a data converter: threading the connection's
  converter through would let an Erlang-term-encoded attribute reach a server that cannot index it.
  """

  alias Temporal.Common.DataConverter
  alias Temporal.Api.Common.V1.{Payload, SearchAttributes}

  @json DataConverter.JSON

  @type value_type :: :text | :keyword | :integer | :float | :boolean | :datetime | :keyword_list
  @type key :: %__MODULE__.Key{name: String.t(), type: value_type()}

  defmodule Key do
    @moduledoc "A typed search attribute key."
    @enforce_keys [:name, :type]
    defstruct [:name, :type]
  end

  @spec key(String.t(), value_type()) :: key()
  def key(name, type), do: %Key{name: name, type: type}

  @doc """
  Builds the `SearchAttributes` proto from a map or keyword list.

  A `nil` value means *delete this attribute*, and is encoded without `type` metadata. That
  omission is load-bearing: the server does not remove an attribute whose payload declares a type,
  so a typed key set to `nil` with its type still attached silently fails to delete. Every SDK
  special-cases it the same way.

  An already-built `SearchAttributes` passes through untouched, so a caller who assembled the proto
  by hand is never double-converted.

  A value given under a plain string or atom key -- one with no `Key` and therefore no declared
  type -- is wrapped in a list, so `"gold"` is written as `["gold"]`. That is the shape the untyped
  converter in every other SDK requires and emits (TypeScript's `SearchAttributePayloadConverter`
  raises `SearchAttribute value must be an array` for anything else), and it is what a peer's
  `decodeSearchAttributes` hands back. Typed keys are *not* wrapped: the typed converter writes the
  bare value alongside the type metadata, and `:keyword_list` is the only list-valued type.
  """
  @spec to_proto(nil | SearchAttributes.t() | map() | [{key() | String.t() | atom(), term()}]) ::
          nil | SearchAttributes.t()
  def to_proto(nil), do: nil
  def to_proto(%SearchAttributes{} = attributes), do: attributes

  def to_proto(values) do
    indexed_fields =
      Map.new(values, fn
        {%Key{name: name}, nil} -> {name, delete_payload()}
        {%Key{name: name, type: type}, value} -> {name, typed_payload(value, type)}
        {name, nil} -> {to_string(name), delete_payload()}
        {name, value} -> {to_string(name), DataConverter.encode_one!(@json, List.wrap(value))}
      end)

    %SearchAttributes{indexed_fields: indexed_fields}
  end

  @doc """
  Reads a `SearchAttributes` proto back into plain values.

  The server records each attribute's type alongside its payload; honouring it is what makes a
  `Datetime` come back as a `DateTime` rather than the ISO-8601 string it was stored as. An
  attribute with no type, or with one this SDK does not recognise, comes back as whatever JSON
  decoded — an unfamiliar type from a newer server must not raise.

  Both array-wrapped and bare untyped values are accepted, because both are on the wire: this SDK
  and TypeScript write `["gold"]`, Go writes the bare value for a single-valued attribute. A
  single-element array with no declared type is unwrapped, which is what keeps
  `to_proto |> from_proto` an identity for the scalar the caller passed in.
  """
  @spec from_proto(nil | SearchAttributes.t()) :: map()
  def from_proto(nil), do: %{}

  def from_proto(%SearchAttributes{indexed_fields: fields}) do
    parse_datetime = fn value ->
      case DateTime.from_iso8601(value) do
        {:ok, datetime, _offset} -> datetime
        _error -> value
      end
    end

    Map.new(fields, fn {key, payload} ->
      type = if is_map(payload.metadata), do: Map.get(payload.metadata, "type")
      value = DataConverter.decode_one!(@json, payload)

      value =
        case {value, type} do
          {[value], "Datetime"} when is_binary(value) ->
            parse_datetime.(value)

          {[value], type} when type != "KeywordList" ->
            value

          {value, "KeywordList"} ->
            List.wrap(value)

          {value, "Datetime"} when is_binary(value) ->
            parse_datetime.(value)

          {value, _type} ->
            value
        end

      {key, value}
    end)
  end

  # The server recognizes deletion by the missing `type` metadata.
  defp delete_payload,
    do: %Payload{metadata: %{"encoding" => "json/plain"}, data: "null"}

  defp typed_payload(value, type) do
    encoded_value = if type == :datetime, do: datetime(value), else: value
    {:ok, data} = Jason.encode(encoded_value)

    %Payload{
      metadata: %{"encoding" => "json/plain", "type" => temporal_type(type)},
      data: data
    }
  end

  defp datetime(%DateTime{} = value), do: DateTime.to_iso8601(value)
  defp datetime(value) when is_binary(value), do: value

  defp temporal_type(:text), do: "Text"
  defp temporal_type(:keyword), do: "Keyword"
  defp temporal_type(:integer), do: "Int"
  defp temporal_type(:float), do: "Double"
  defp temporal_type(:boolean), do: "Bool"
  defp temporal_type(:datetime), do: "Datetime"
  defp temporal_type(:keyword_list), do: "KeywordList"
end
