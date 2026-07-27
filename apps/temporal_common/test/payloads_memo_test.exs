defmodule Temporal.Common.PayloadsMemoTest do
  @moduledoc """
  `Payloads.memo/2` is the SDK's single Memo implementation, so it has to accept every shape the
  call sites converging on it actually pass.

  Three separate copies of Memo encoding once existed in the tree and this module had no production
  caller at all, which is how a module can be green and still be wrong: it was tested for the
  shapes it was written with, not the shapes real callers hand it. Each test below names the caller
  whose argument it covers.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{Memo, Payload}
  alias Temporal.Common.Payloads
  alias Temporal.Common.Test.RecordingCodec

  setup do
    RecordingCodec.reset()

    context = %{
      data_converter: Temporal.Common.DataConverter.ErlangTerm,
      payload_codecs: [RecordingCodec]
    }

    {:ok, context: context}
  end

  test "memo/2 routes fields through the codec chain", %{context: context} do
    Payloads.memo([{"key", "value"}], context)

    assert [{:encode, _context}] = RecordingCodec.contexts()
  end

  test "header/2 does NOT route through the codec chain", %{context: context} do
    Payloads.header([{"key", "value"}], context)

    assert RecordingCodec.contexts() == [],
           "Header must stay plaintext so trace context and interceptor metadata " <>
             "remain readable without codec keys"
  end

  test "memo round-trips through decode_memo/2", %{context: context} do
    memo = Payloads.memo([{"key", "value"}], context)

    assert %{"key" => "value"} = Payloads.decode_memo(memo, context)
  end

  test "memo/2 still works with a bare converter module" do
    memo = Payloads.memo([{"key", "value"}], Temporal.Common.DataConverter.ErlangTerm)

    assert %{"key" => "value"} =
             Payloads.decode_memo(memo, Temporal.Common.DataConverter.ErlangTerm)
  end

  test "decode_memo/2 handles a nil memo" do
    assert Payloads.decode_memo(nil, Temporal.Common.DataConverter.ErlangTerm) == %{}
  end

  test "memo keys are stringified", %{context: context} do
    memo = Payloads.memo([answer: 42], context)

    assert Map.has_key?(memo.fields, "answer")
  end

  describe "the shapes real callers pass" do
    test "a map with string keys -- Temporal.Client.Workflow start options", %{context: context} do
      memo = Payloads.memo(%{"tenant" => "acme", "region" => "eu"}, context)

      assert Payloads.decode_memo(memo, context) == %{"tenant" => "acme", "region" => "eu"}
    end

    test "a keyword list -- the same option given the Elixir way", %{context: context} do
      assert Payloads.memo([tenant: "acme"], context)
             |> Payloads.decode_memo(context) == %{"tenant" => "acme"}
    end

    test "nil, meaning no memo at all", %{context: context} do
      assert Payloads.memo(nil, context) == nil
      assert Payloads.decode_memo(nil, context) == %{}
    end

    test "an already-built %Memo{}, passed through untouched", %{context: context} do
      built = Payloads.memo(%{"tenant" => "acme"}, context)

      assert Payloads.memo(built, context) == built
      assert Payloads.decode_memo(built, context) == %{"tenant" => "acme"}
    end

    test "an empty memo, on both sides", %{context: context} do
      assert Payloads.memo(%{}, context) == %Memo{fields: %{}}
      assert Payloads.decode_memo(%Memo{fields: %{}}, context) == %{}
      assert Payloads.decode_memo(%Memo{}, context) == %{}
    end

    test "a Memo read back from the server -- Temporal.Client.Description", %{context: context} do
      from_server = %Memo{
        fields: %{
          "tenant" => %Payload{metadata: %{"encoding" => "json/plain"}, data: ~s("acme")}
        }
      }

      assert Payloads.decode_memo(from_server, context) == %{"tenant" => "acme"}
    end
  end

  test "a value the converter cannot read raises rather than degrading", %{context: context} do
    memo = %Memo{
      fields: %{"x" => %Payload{metadata: %{"encoding" => "binary/from-another-sdk"}, data: "zz"}}
    }

    assert_raise ArgumentError, fn -> Payloads.decode_memo(memo, context) end
  end
end
