defmodule Temporal.Common.HeaderTest do
  @moduledoc """
  Headers must never run the payload codec chain, and memo always must.

  Both halves matter. Header carries trace context and interceptor metadata that infrastructure
  reads *before* it holds any codec key, so encrypting it silently breaks OpenTelemetry
  propagation. The SDK previously had six header implementations, three of which ran the codec on
  encode and two of which ran it on decode — so a header written in plaintext on one path was read
  through the codec on another.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.{DataConverter, Payloads, RawValue}

  defmodule TaggingCodec do
    @behaviour Temporal.Common.PayloadCodec

    @encoding "binary/tagged"

    @impl true
    def encode(payloads, _context), do: {:ok, Enum.map(payloads, &tag/1)}

    @impl true
    def decode(payloads, _context), do: {:ok, Enum.map(payloads, &untag/1)}

    defp tag(%Payload{} = payload) do
      %Payload{
        metadata: %{"encoding" => @encoding},
        data: Payload.encode(payload)
      }
    end

    defp untag(%Payload{metadata: %{"encoding" => @encoding}, data: data}),
      do: Payload.decode(data)

    defp untag(payload), do: payload
  end

  defp context do
    %{data_converter: DataConverter.ErlangTerm, payload_codecs: [TaggingCodec]}
  end

  describe "codec boundary" do
    test "header does not run the codec, on either side" do
      header = Payloads.header(%{"_tracer-data" => %{"traceparent" => "00-abc"}}, context())

      for {_key, payload} <- header.fields do
        refute payload.metadata["encoding"] == "binary/tagged"
      end

      assert Payloads.decode_header(header, context()) ==
               %{"_tracer-data" => %{"traceparent" => "00-abc"}}
    end

    test "memo does run the codec, on both sides" do
      memo = Payloads.memo(%{"tenant" => "acme"}, context())

      for {_key, payload} <- memo.fields do
        assert payload.metadata["encoding"] == "binary/tagged"
      end

      assert Payloads.decode_memo(memo, context()) == %{"tenant" => "acme"}
    end
  end

  describe "round-trip" do
    test "survives header -> decode_header" do
      values = %{"a" => "one", "b" => %{"nested" => true}}

      assert Payloads.decode_header(Payloads.header(values, context()), context()) == values
    end

    test "nil in, nil out" do
      assert Payloads.header(nil, context()) == nil
      assert Payloads.decode_header(nil, context()) == %{}
    end

    test "a non-header value decodes to an empty map rather than raising" do
      assert Payloads.decode_header(:garbage, context()) == %{}
    end
  end

  describe "tolerance" do
    test "a field this converter cannot read survives as raw bytes" do
      foreign = %Payload{metadata: %{"encoding" => "binary/from-another-sdk"}, data: <<1, 2, 3>>}
      header = %Temporal.Api.Common.V1.Header{fields: %{"x" => foreign}}

      assert %{"x" => %RawValue{data: <<1, 2, 3>>, metadata: metadata}} =
               Payloads.decode_header(header, context())

      assert metadata["encoding"] == "binary/from-another-sdk"
    end
  end
end
