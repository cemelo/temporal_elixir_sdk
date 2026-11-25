defmodule Temporal.Common.CodecHeadersTest do
  @moduledoc """
  Headers go through the payload codec chain only when the context opts in.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{Header, Payload}
  alias Temporal.Common.PayloadCodec.Zlib
  alias Temporal.Common.Payloads

  defmodule Splitting do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context), do: {:ok, payloads ++ payloads}
    @impl true
    def decode(payloads, _context), do: {:ok, payloads}
  end

  defmodule Exploding do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context), do: {:ok, payloads}
    @impl true
    def decode(_payloads, _context), do: raise("no key")
  end

  defp context(overrides \\ %{}) do
    Map.merge(
      %{
        data_converter: Temporal.Common.DataConverter.Default,
        payload_codecs: [Zlib],
        codec_headers: true
      },
      overrides
    )
  end

  test "headers stay clear of the codec without the opt-in" do
    %Header{fields: fields} =
      Payloads.header(%{"trace" => "abc"}, context(%{codec_headers: false}))

    assert fields["trace"].metadata["encoding"] == "json/plain"
  end

  test "an opted-in context encodes each field and decodes it back" do
    context = context()
    %Header{fields: fields} = header = Payloads.header(%{"trace" => "abc", "n" => 1}, context)

    assert Enum.all?(fields, fn {_key, payload} ->
             payload.metadata["encoding"] == "binary/zlib"
           end)

    assert Payloads.decode_header(header, context) == %{"trace" => "abc", "n" => 1}
  end

  test "an opted-in reader still reads a header that was never encoded" do
    plain = Payloads.header(%{"trace" => "abc"}, context(%{codec_headers: false}))

    assert Payloads.decode_header(plain, context()) == %{"trace" => "abc"}
  end

  test "codec_decode_header/2 keeps the Header shape and is a no-op without the opt-in" do
    encoded = Payloads.header(%{"trace" => "abc"}, context())

    assert %Header{fields: %{"trace" => %Payload{metadata: %{"encoding" => "json/plain"}}}} =
             Payloads.codec_decode_header(encoded, context())

    assert Payloads.codec_decode_header(encoded, context(%{codec_headers: false})) == encoded
    assert Payloads.codec_decode_header(nil, context()) == nil
  end

  test "a codec that cannot decode a field leaves it as it arrived instead of raising" do
    plain = Payloads.header(%{"trace" => "abc"}, context(%{codec_headers: false}))

    assert Payloads.decode_header(plain, context(%{payload_codecs: [Exploding]})) ==
             %{"trace" => "abc"}
  end

  test "one marked header is encoded without opting the others in" do
    context = context(%{codec_headers: false})

    %Header{fields: fields} =
      header =
      Payloads.header(
        %{"trace" => Payloads.codec_encoded(%{"traceparent" => "t"}), "plain" => 1},
        context
      )

    assert fields["trace"].metadata["encoding"] == "binary/zlib"
    assert fields["plain"].metadata["encoding"] == "json/plain"

    # A reader that opted in gets the value back; one that did not gets the undecoded bytes.
    assert Payloads.decode_header(header, context()) == %{
             "trace" => %{"traceparent" => "t"},
             "plain" => 1
           }

    assert %Temporal.Common.RawValue{} = Payloads.decode_header(header, context)["trace"]
  end

  test "a codec that does not return one payload per header is refused" do
    assert_raise ArgumentError, ~r/exactly one payload for header "trace"/, fn ->
      Payloads.header(%{"trace" => "abc"}, context(%{payload_codecs: [Splitting]}))
    end
  end
end
