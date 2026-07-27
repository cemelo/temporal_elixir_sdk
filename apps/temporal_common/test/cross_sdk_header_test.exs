defmodule Temporal.Common.CrossSdkHeaderTest do
  @moduledoc """
  Headers and search attributes, in the shapes peers actually put on the wire.

  Both are formats where a mismatch is silent rather than loud. A header read through the payload
  codec comes back as bytes nobody notices until trace propagation stops working; a search
  attribute delete that still declares its type is simply ignored by the server, and the attribute
  stays. Neither shows up as an error.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{Header, Payload, SearchAttributes}
  alias Temporal.Common.{DataConverter, Payloads}

  @tracer_header %Header{
    fields: %{
      "_tracer-data" => %Payload{
        metadata: %{"encoding" => "json/plain"},
        data: ~s({"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"})
      }
    }
  }

  describe "headers" do
    test "a peer's trace header reads back without a codec" do
      decoded = Payloads.decode_header(@tracer_header, DataConverter.Standard)

      assert %{"_tracer-data" => %{"traceparent" => traceparent}} = decoded
      assert traceparent =~ "0af7651916cd43dd8448eb211c80319c"
    end

    test "this SDK writes the same shape a peer reads" do
      carrier = %{"traceparent" => "00-abc-def-01"}
      header = Payloads.header(%{"_tracer-data" => carrier}, DataConverter.Standard)

      assert %Payload{metadata: %{"encoding" => "json/plain"}, data: data} =
               header.fields["_tracer-data"]

      assert Jason.decode!(data) == carrier
    end

    test "the trace context helper finds a peer's carrier" do
      carrier =
        @tracer_header
        |> Payloads.decode_header(DataConverter.Standard)
        |> Temporal.Common.TraceContext.fetch()

      assert {"traceparent", _value} = List.keyfind(carrier, "traceparent", 0)
    end
  end

  describe "headers and the configured data converter" do
    @converters [
      DataConverter.ErlangTerm,
      DataConverter.JSON,
      DataConverter.Standard,
      DataConverter.StandardWithProtobufs
    ]

    test "trace context is json/plain whatever the connection is configured with" do
      carrier = %{"traceparent" => "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}

      for converter <- @converters do
        header = Payloads.header(%{"_tracer-data" => carrier}, converter)

        assert %Payload{metadata: %{"encoding" => "json/plain"}, data: data} =
                 header.fields["_tracer-data"],
               "#{inspect(converter)} wrote a header no peer can read"

        assert Jason.decode!(data) == carrier
      end
    end

    test "so does ordinary interceptor metadata" do
      for converter <- @converters do
        header = Payloads.header(%{"tenant" => "acme", "attempt" => 2}, converter)

        for {_key, payload} <- header.fields do
          assert payload.metadata["encoding"] == "json/plain"
        end
      end
    end

    test "and it reads back through a converter that owns none of those encodings" do
      header = Payloads.header(%{"tenant" => "acme"}, DataConverter.ErlangTerm)

      for converter <- @converters do
        assert Payloads.decode_header(header, converter) == %{"tenant" => "acme"}
      end
    end

    test "a header already on the wire as binary/erlang-term still decodes" do
      legacy = %Header{
        fields: %{
          "_tracer-data" =>
            Temporal.Common.DataConverter.encode_one!(
              DataConverter.ErlangTerm,
              %{"traceparent" => "00-abc-def-01"}
            )
        }
      }

      assert legacy.fields["_tracer-data"].metadata["encoding"] == "binary/erlang-term"

      assert Payloads.decode_header(legacy, DataConverter.Standard) ==
               %{"_tracer-data" => %{"traceparent" => "00-abc-def-01"}}
    end

    test "a value JSON cannot represent keeps the native encoding rather than being mangled" do
      header =
        Payloads.header(%{"native" => {:tuple, :value}, "atom" => :gold}, DataConverter.JSON)

      assert header.fields["native"].metadata["encoding"] == "binary/erlang-term"
      assert header.fields["atom"].metadata["encoding"] == "binary/erlang-term"

      assert Payloads.decode_header(header, DataConverter.JSON) ==
               %{"native" => {:tuple, :value}, "atom" => :gold}
    end
  end

  describe "search attributes" do
    test "a typed value from a peer decodes to the type it declares" do
      attributes = %SearchAttributes{
        indexed_fields: %{
          "StartedAt" => %Payload{
            metadata: %{"encoding" => "json/plain", "type" => "Datetime"},
            data: ~s("2026-07-26T12:00:00Z")
          },
          "Tier" => %Payload{
            metadata: %{"encoding" => "json/plain", "type" => "Keyword"},
            data: ~s("gold")
          },
          "Tags" => %Payload{
            metadata: %{"encoding" => "json/plain", "type" => "KeywordList"},
            data: ~s(["a","b"])
          }
        }
      }

      decoded = Temporal.Common.SearchAttributes.from_proto(attributes)

      assert %DateTime{} = decoded["StartedAt"]
      assert decoded["Tier"] == "gold"
      assert decoded["Tags"] == ["a", "b"]
    end

    test "a delete written by a peer reads as nil, in either encoding" do
      for payload <- [
            %Payload{metadata: %{"encoding" => "binary/null"}, data: ""},
            %Payload{metadata: %{"encoding" => "json/plain"}, data: "null"}
          ] do
        attributes = %SearchAttributes{indexed_fields: %{"Tier" => payload}}

        assert %{"Tier" => nil} = Temporal.Common.SearchAttributes.from_proto(attributes)
      end
    end

    test "this SDK's delete carries no type, which is what makes it delete" do
      assert %SearchAttributes{indexed_fields: %{"Tier" => payload}} =
               Temporal.Common.SearchAttributes.to_proto(%{"Tier" => nil})

      refute Map.has_key?(payload.metadata, "type")
    end
  end
end
