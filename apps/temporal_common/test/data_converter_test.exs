defmodule Temporal.Common.DataConverterTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.{DataConverter, Duration, FailureConverter, RawValue, SearchAttributes}
  alias Temporal.Common.DataConverter.{Default, ErlangTerm, JSON}

  defmodule FailingEncoder do
    def to_payload(_value), do: {:error, :encode_failed}
    def from_payload(_payload), do: {:ok, :unused}
  end

  defmodule FailingDecoder do
    def to_payload(_value), do: {:ok, %Payload{}}
    def from_payload(_payload), do: {:error, :decode_failed}
  end

  test "the default converter preserves native Elixir values" do
    values = [nil, {:ok, :ready}, %{{1, 2} => MapSet.new([:a, :b]), answer: 42}]
    payloads = DataConverter.encode(Default, values)

    assert Enum.all?(payloads.payloads, fn payload ->
             payload.metadata["encoding"] == "binary/erlang-term"
           end)

    assert values == DataConverter.decode(Default, payloads)
    assert values == DataConverter.decode(ErlangTerm, payloads)
  end

  test "JSON conversion remains available for polyglot Workflows" do
    values = [nil, "hello", 42, 1.5, true, %{"nested" => [1, 2]}]
    payloads = DataConverter.encode(JSON, values)

    assert Enum.map(payloads.payloads, & &1.metadata["encoding"]) == [
             "binary/null",
             "json/plain",
             "json/plain",
             "json/plain",
             "json/plain",
             "json/plain"
           ]

    assert values == DataConverter.decode(JSON, payloads)
    assert values == DataConverter.decode(ErlangTerm, payloads)
  end

  test "map conversion and converter failures retain useful context" do
    encoded = DataConverter.encode_map(ErlangTerm, %{"state" => {:ok, true}, answer: 42})
    assert Map.keys(encoded) |> Enum.sort() == ["answer", "state"]

    assert DataConverter.decode_map(ErlangTerm, encoded) == %{
             "answer" => 42,
             "state" => {:ok, true}
           }

    assert DataConverter.decode(ErlangTerm, nil) == []

    assert_raise ArgumentError, ~r/cannot encode Temporal payload: :encode_failed/, fn ->
      DataConverter.encode_one!(FailingEncoder, :value)
    end

    assert_raise ArgumentError, ~r/cannot decode Temporal payload: :decode_failed/, fn ->
      DataConverter.decode_one!(FailingDecoder, %Payload{})
    end
  end

  test "JSON handles raw, binary, native, and unsupported payload encodings" do
    payload = %Payload{metadata: %{"encoding" => "custom"}, data: "raw"}
    assert JSON.to_payload(payload) == {:ok, payload}

    raw = %RawValue{metadata: %{"encoding" => "raw/custom"}, data: "bytes"}

    assert {:ok, %Payload{metadata: %{"encoding" => "raw/custom"}, data: "bytes"}} =
             JSON.to_payload(raw)

    binary = <<255, 0, 1>>
    assert {:ok, encoded_binary} = JSON.to_payload(binary)
    assert encoded_binary.metadata["encoding"] == "binary/plain"
    assert JSON.from_payload(encoded_binary) == {:ok, binary}

    native = :erlang.term_to_binary({:native, 42})

    assert JSON.from_payload(%Payload{
             metadata: %{"encoding" => "binary/erlang-term"},
             data: native
           }) == {:ok, {:native, 42}}

    assert {:error, _} =
             JSON.from_payload(%Payload{
               metadata: %{"encoding" => "binary/erlang-term"},
               data: "invalid"
             })

    assert JSON.from_payload(%Payload{metadata: %{}, data: "unknown"}) ==
             {:error, {:unsupported_payload_encoding, nil}}

    assert {:error, %Jason.DecodeError{}} =
             JSON.from_payload(%Payload{
               metadata: %{"encoding" => "json/plain"},
               data: "invalid-json"
             })
  end

  test "converters declare the encodings they own on decode" do
    assert ErlangTerm.encodings() == ["binary/erlang-term"]
    assert JSON.encodings() == ["json/plain", "binary/null", "binary/plain"]
    assert Default.encodings() == ErlangTerm.encodings()
  end

  test "raw payloads pass through the native converter" do
    payload = %Payload{metadata: %{"encoding" => "custom/test"}, data: "payload"}
    raw = %RawValue{metadata: %{"encoding" => "custom/raw"}, data: "raw"}

    assert payload == DataConverter.encode_one!(ErlangTerm, payload)

    assert %Payload{metadata: %{"encoding" => "custom/raw"}, data: "raw"} =
             DataConverter.encode_one!(ErlangTerm, raw)
  end

  test "keeps Search Attributes in the server-indexable JSON format" do
    key = SearchAttributes.key("CustomKeywordField", :keyword)
    attributes = SearchAttributes.to_proto(%{key => "elixir"})
    payload = attributes.indexed_fields["CustomKeywordField"]

    assert payload.metadata == %{"encoding" => "json/plain", "type" => "Keyword"}
    assert Jason.decode!(payload.data) == "elixir"
  end

  test "converts all supported duration forms" do
    assert Duration.to_milliseconds({1.5, :second}) == 1_500
    assert %Google.Protobuf.Duration{seconds: 60, nanos: 0} = Duration.to_proto({1, :minute})
  end

  test "round trips application failures with native details" do
    error = %Temporal.Failure.ApplicationError{
      message: "bad input",
      type: "BadInput",
      non_retryable: true,
      details: [{:invalid, :name}]
    }

    converted = error |> FailureConverter.to_failure() |> FailureConverter.from_failure()
    assert converted.message == "bad input"
    assert converted.type == "BadInput"
    assert converted.non_retryable
    assert converted.details == [{:invalid, :name}]
  end
end
