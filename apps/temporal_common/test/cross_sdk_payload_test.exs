defmodule Temporal.Common.CrossSdkPayloadTest do
  @moduledoc """
  Wire-format conformance against the shapes the cross-SDK protocol defines.

  Every suite in this SDK used to round-trip it against itself, which is why a Nexus operation
  token no other SDK would accept, a trace header no peer could read, and a search-attribute
  delete the server ignored all shipped green. These fixtures are the systematic remedy: they
  encode the protocol's shapes rather than ours, and assert *both* directions.

  The encode direction is the one that matters. A decoder can be lenient and still pass; an
  encoder that emits the wrong bytes is invisible until a peer rejects them in production.

  Regenerate with `node scripts/gen_cross_sdk_fixtures.mjs`.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.DataConverter

  @fixtures __DIR__
            |> Path.join("fixtures/cross_sdk/payloads.json")
            |> File.read!()
            |> Jason.decode!()

  defp payload(%{"payload" => %{"metadata" => metadata, "data" => data}}) do
    %Payload{
      metadata: Map.new(metadata, fn {k, v} -> {k, Base.decode64!(v)} end),
      data: Base.decode64!(data)
    }
  end

  defp expected(%{"value" => %{"__bytes__" => bytes}}), do: :binary.list_to_bin(bytes)
  defp expected(%{"value" => value}), do: value

  describe "decode" do
    for fixture <- @fixtures do
      @fixture fixture

      test "reads #{fixture["name"]} written by a peer SDK" do
        assert {:ok, value} = DataConverter.Standard.from_payload(payload(@fixture))
        assert value == expected(@fixture)
      end
    end

    test "refuses an encoding the chain does not claim" do
      foreign = %Payload{metadata: %{"encoding" => "binary/from-a-newer-sdk"}, data: <<1>>}

      assert {:error, {:unknown_payload_encoding, "binary/from-a-newer-sdk"}} =
               DataConverter.Standard.from_payload(foreign)
    end

    test "an Erlang term is readable only by a chain that claims it" do
      {:ok, term} = DataConverter.ErlangTerm.to_payload({:a, :tuple})

      assert {:error, {:unknown_payload_encoding, "binary/erlang-term"}} =
               DataConverter.Standard.from_payload(term)

      assert {:ok, {:a, :tuple}} = DataConverter.ErlangTerm.from_payload(term)
    end
  end

  describe "encode" do
    for fixture <- @fixtures,
        fixture["name"] != "json_null" do
      @fixture fixture

      test "writes #{fixture["name"]} exactly as a peer SDK would" do
        assert {:ok, %Payload{} = produced} =
                 DataConverter.Standard.to_payload(expected(@fixture))

        assert produced.metadata["encoding"] == @fixture["encoding"]
        assert produced.data == payload(@fixture).data
      end
    end

    test "nil is emitted as binary/null, which every SDK reads as absent" do
      assert {:ok, %Payload{metadata: %{"encoding" => "binary/null"}, data: <<>>}} =
               DataConverter.Standard.to_payload(nil)
    end
  end

  describe "round trip" do
    for fixture <- @fixtures do
      @fixture fixture

      test "survives decode then encode for #{fixture["name"]}" do
        {:ok, value} = DataConverter.Standard.from_payload(payload(@fixture))
        assert {:ok, %Payload{}} = DataConverter.Standard.to_payload(value)
      end
    end
  end
end
