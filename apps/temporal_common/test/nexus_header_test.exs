defmodule Temporal.Common.NexusHeaderTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.{NexusHeader, TraceContext}

  @traceparent "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"

  test "produces a string => string map" do
    assert NexusHeader.normalize(%{"x-tenant" => "acme"}) == %{"x-tenant" => "acme"}
    assert NexusHeader.normalize(nil) == %{}
    assert NexusHeader.normalize([]) == %{}
  end

  test "accepts atom names and scalar values" do
    assert NexusHeader.normalize(%{:"x-tenant" => "acme"}) == %{"x-tenant" => "acme"}
    assert NexusHeader.normalize(%{"retries" => 3}) == %{"retries" => "3"}
    assert NexusHeader.normalize(%{"ratio" => 1.5}) == %{"ratio" => "1.5"}
    assert NexusHeader.normalize(%{"mode" => :fast}) == %{"mode" => "fast"}
  end

  test "sends names as given, since handlers normalise on receipt" do
    assert NexusHeader.normalize(%{"X-Tenant" => "acme"}) == %{"X-Tenant" => "acme"}
  end

  test "accepts a flat trace carrier" do
    headers =
      TraceContext.put_flat(%{"x-tenant" => "acme"}, fn c ->
        c ++ [{"traceparent", @traceparent}]
      end)

    assert NexusHeader.normalize(headers) ==
             %{"x-tenant" => "acme", "traceparent" => @traceparent}
  end

  test "refuses a payload-valued trace header instead of crashing on the wire" do
    headers = TraceContext.put(%{}, fn c -> c ++ [{"traceparent", @traceparent}] end)

    assert_raise ArgumentError, ~r/put_flat\/2/, fn -> NexusHeader.normalize(headers) end
  end

  test "names a bad value in the error" do
    assert_raise ArgumentError, ~r/"x-tenant"/, fn ->
      NexusHeader.normalize(%{"x-tenant" => %{nested: true}})
    end
  end

  test "refuses a non-string name" do
    assert_raise ArgumentError, ~r/names must be strings/, fn ->
      NexusHeader.normalize(%{1 => "value"})
    end
  end
end
