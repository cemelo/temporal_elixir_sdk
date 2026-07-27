defmodule Temporal.Common.TraceContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.TraceContext

  @traceparent "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

  test "round-trips propagator pairs through a Temporal header" do
    inject = fn carrier ->
      carrier ++ [{"traceparent", @traceparent}, {"tracestate", "vendor=value"}]
    end

    headers = TraceContext.put(%{}, inject)

    assert Map.fetch!(headers, TraceContext.header_key()) ==
             %{"traceparent" => @traceparent, "tracestate" => "vendor=value"}

    assert TraceContext.fetch(headers) |> Enum.sort() ==
             [{"traceparent", @traceparent}, {"tracestate", "vendor=value"}]
  end

  test "adds no header when the propagator has nothing to inject" do
    assert TraceContext.put(%{}, fn carrier -> carrier end) == %{}
    assert TraceContext.put(%{"user" => "value"}, fn _ -> [] end) == %{"user" => "value"}
  end

  test "keeps user headers alongside trace context" do
    inject = fn carrier -> carrier ++ [{"traceparent", @traceparent}] end

    assert %{"user" => "value", "_tracer-data" => _} =
             TraceContext.put(%{"user" => "value"}, inject)
  end

  test "reads nothing from absent, foreign, or malformed headers" do
    assert TraceContext.fetch(nil) == []
    assert TraceContext.fetch(%{}) == []
    assert TraceContext.fetch(%{"other" => "value"}) == []
    assert TraceContext.fetch(%{TraceContext.header_key() => "not-a-map"}) == []
    assert TraceContext.fetch(%{TraceContext.header_key() => %{"k" => 1}}) == []
    assert TraceContext.fetch(:not_a_map) == []
  end

  test "uses the private header key replay comparison strips" do
    assert TraceContext.header_key() == "_tracer-data"
  end

  describe "flat carriers (Nexus)" do
    test "spreads propagator pairs in as top-level string keys" do
      inject = fn carrier ->
        carrier ++ [{"traceparent", @traceparent}, {"tracestate", "vendor=value"}]
      end

      headers = TraceContext.put_flat(%{}, inject)

      assert headers == %{"traceparent" => @traceparent, "tracestate" => "vendor=value"}
      refute Map.has_key?(headers, TraceContext.header_key())
    end

    test "every value is a string, so the header survives protobuf encoding" do
      inject = fn carrier -> carrier ++ [{:traceparent, @traceparent}] end

      for {key, value} <- TraceContext.put_flat(%{}, inject) do
        assert is_binary(key)
        assert is_binary(value)
      end
    end

    test "keeps user headers alongside trace context" do
      inject = fn carrier -> carrier ++ [{"traceparent", @traceparent}] end

      assert TraceContext.put_flat(%{"x-tenant" => "acme"}, inject) ==
               %{"x-tenant" => "acme", "traceparent" => @traceparent}
    end

    test "reads a carrier a peer SDK wrote as flat keys" do
      headers = %{"traceparent" => @traceparent, "x-tenant" => "acme"}

      assert TraceContext.fetch(headers) == []
      assert {"traceparent", @traceparent} in TraceContext.fetch_flat(headers)
    end

    test "normalises names on read, since Nexus matches them case-insensitively" do
      assert {"traceparent", @traceparent} in TraceContext.fetch_flat(%{
               "Traceparent" => @traceparent
             })
    end

    test "reads nothing from absent or malformed headers" do
      assert TraceContext.fetch_flat(nil) == []
      assert TraceContext.fetch_flat(%{}) == []
      assert TraceContext.fetch_flat(%{"k" => 1}) == []
      assert TraceContext.fetch_flat(:not_a_map) == []
    end

    test "round-trips through the flat form" do
      inject = fn carrier -> carrier ++ [{"traceparent", @traceparent}] end

      assert %{} |> TraceContext.put_flat(inject) |> TraceContext.fetch_flat() ==
               [{"traceparent", @traceparent}]
    end
  end
end
