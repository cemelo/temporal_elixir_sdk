defmodule Temporal.Common.HelpersTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.{Duration, PayloadCodec, Payloads, RetryPolicy, SearchAttributes, UUID}

  defmodule CodecA do
    def encode(payloads, _context), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "A"})}

    def decode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: String.trim_trailing(&1.data, "A")})}
  end

  defmodule CodecB do
    def encode(payloads, _context), do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "B"})}

    def decode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: String.trim_trailing(&1.data, "B")})}
  end

  defmodule FailingCodec do
    def encode(_payloads, _context), do: {:error, :encode_failed}
    def decode(_payloads, _context), do: {:error, :decode_failed}
  end

  test "payload codec chains encode forward and decode in reverse" do
    payloads = [%Payload{data: "value"}]
    context = Temporal.Common.SerializationContext.empty()

    assert {:ok, [%Payload{data: "valueAB"}]} =
             PayloadCodec.encode([CodecA, CodecB], payloads, context)

    assert {:ok, ^payloads} =
             PayloadCodec.decode([CodecA, CodecB], [%Payload{data: "valueAB"}], context)

    assert {:error, :encode_failed} =
             PayloadCodec.encode([CodecA, FailingCodec, CodecB], payloads, context)

    assert {:error, :decode_failed} =
             PayloadCodec.decode([CodecA, FailingCodec], payloads, context)

    assert {:error, %FunctionClauseError{}} =
             Temporal.Common.PayloadCodec.Zlib.encode([:invalid], context)
  end

  test "zlib payload codec round-trips encoded payloads and rejects corrupt data" do
    payloads = [%Payload{metadata: %{"encoding" => "json/plain"}, data: ~s({"value":42})}]
    context = Temporal.Common.SerializationContext.empty()

    assert {:ok, [compressed]} = Temporal.Common.PayloadCodec.Zlib.encode(payloads, context)
    assert compressed.metadata["encoding"] == "binary/zlib"
    refute compressed.data == hd(payloads).data
    assert {:ok, ^payloads} = Temporal.Common.PayloadCodec.Zlib.decode([compressed], context)

    assert {:ok, ^payloads} = Temporal.Common.PayloadCodec.Zlib.decode(payloads, context)

    assert {:error, _} =
             Temporal.Common.PayloadCodec.Zlib.decode(
               [%Payload{metadata: %{"encoding" => "binary/zlib"}, data: "corrupt"}],
               context
             )
  end

  test "payload helpers build payload collections, memo, headers, and map payloads" do
    encoded = Payloads.encode({:native, 42})
    assert Payloads.decode(encoded) == [native: 42]

    memo = Payloads.memo(answer: 42)
    header = Payloads.header(trace: {:id, 1})
    mapped = Payloads.map_payloads(answer: 42)

    assert map_size(memo.fields) == 1
    assert map_size(header.fields) == 1
    assert %{payloads: [_]} = mapped["answer"]
  end

  test "retry policies accept structs, keywords, maps, protobufs, and nil" do
    assert RetryPolicy.to_proto(nil) == nil

    policy =
      RetryPolicy.to_proto(
        initial_interval: {2, :second},
        backoff_coefficient: 3.0,
        maximum_interval: {1, :minute},
        maximum_attempts: 5,
        non_retryable_error_types: ["Fatal"]
      )

    assert policy.initial_interval.seconds == 2
    assert policy.maximum_interval.seconds == 60
    assert policy.backoff_coefficient == 3.0
    assert policy.maximum_attempts == 5
    assert policy.non_retryable_error_types == ["Fatal"]
    assert RetryPolicy.to_proto(policy) == policy
    assert RetryPolicy.to_proto(%RetryPolicy{maximum_attempts: 2}).maximum_attempts == 2

    defaults = RetryPolicy.to_proto(%{})
    assert defaults.initial_interval.seconds == 1
    assert defaults.backoff_coefficient == 2.0
    assert defaults.maximum_interval == nil
    assert defaults.maximum_attempts == 0
    assert defaults.non_retryable_error_types == []
  end

  test "Duration supports every unit, protobuf values, deadlines, and infinity" do
    assert Duration.to_milliseconds(25) == 25
    assert Duration.to_milliseconds({2, :millisecond}) == 2
    assert Duration.to_milliseconds({2, :second}) == 2_000
    assert Duration.to_milliseconds({2, :minute}) == 120_000
    assert Duration.to_milliseconds({2, :hour}) == 7_200_000
    assert Duration.to_milliseconds({2, :day}) == 172_800_000

    proto = %Google.Protobuf.Duration{seconds: 2, nanos: 500_000_000}
    assert Duration.to_milliseconds(proto) == 2_500
    assert Duration.to_proto(proto) == proto
    assert Duration.to_proto(nil) == nil
    assert Duration.deadline(nil) == :infinity
    assert Duration.remaining(:infinity) == :infinity
    assert Duration.remaining(System.monotonic_time(:millisecond) - 1) == 0
    assert Duration.remaining(Duration.deadline(100)) in 0..100
  end

  test "Search Attributes encode every typed value and decode untyped fields" do
    datetime = ~U[2025-01-02 03:04:05Z]

    values = %{
      SearchAttributes.key("Text", :text) => "text",
      SearchAttributes.key("Keyword", :keyword) => "keyword",
      SearchAttributes.key("Integer", :integer) => 42,
      SearchAttributes.key("Float", :float) => 1.5,
      SearchAttributes.key("Boolean", :boolean) => true,
      SearchAttributes.key("Datetime", :datetime) => datetime,
      SearchAttributes.key("KeywordList", :keyword_list) => ["a", "b"]
    }

    proto = SearchAttributes.to_proto(values)

    assert Map.new(proto.indexed_fields, fn {name, payload} ->
             {name, payload.metadata["type"]}
           end) == %{
             "Text" => "Text",
             "Keyword" => "Keyword",
             "Integer" => "Int",
             "Float" => "Double",
             "Boolean" => "Bool",
             "Datetime" => "Datetime",
             "KeywordList" => "KeywordList"
           }

    assert proto.indexed_fields["Datetime"].data == Jason.encode!(DateTime.to_iso8601(datetime))
    assert SearchAttributes.from_proto(nil) == %{}

    untyped = SearchAttributes.to_proto(%{plain: %{value: 1}})
    assert SearchAttributes.from_proto(untyped) == %{"plain" => %{"value" => 1}}
  end

  test "UUIDs have RFC 4122 version and variant bits" do
    values = Enum.map(1..20, fn _ -> UUID.v4() end)
    assert length(Enum.uniq(values)) == 20

    assert Enum.all?(values, fn value ->
             value =~ ~r/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i
           end)
  end
end
