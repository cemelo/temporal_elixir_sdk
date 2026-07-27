defmodule Temporal.Common.PayloadCodecTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.Payload
  alias Temporal.Common.{PayloadCodec, SerializationContext}
  alias Temporal.Common.Test.RecordingCodec

  defmodule TagA do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "A"})}

    @impl true
    def decode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "a"})}
  end

  defmodule TagB do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "B"})}

    @impl true
    def decode(payloads, _context),
      do: {:ok, Enum.map(payloads, &%{&1 | data: &1.data <> "b"})}
  end

  defmodule Failing do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(_payloads, _context), do: {:error, :nope}

    @impl true
    def decode(_payloads, _context), do: {:error, :nope}
  end

  setup do
    RecordingCodec.reset()
    :ok
  end

  defp payload, do: %Payload{metadata: %{"encoding" => "binary/plain"}, data: "hi"}

  test "encode/3 hands the context to each codec" do
    context = SerializationContext.new(namespace: "ns-1", workflow_id: "wf-1")

    assert {:ok, [_]} = PayloadCodec.encode([RecordingCodec], [payload()], context)
    assert [{:encode, ^context}] = RecordingCodec.contexts()
  end

  test "decode/3 hands the context to each codec" do
    context = SerializationContext.new(namespace: "ns-2")

    assert {:ok, [_]} = PayloadCodec.decode([RecordingCodec], [payload()], context)
    assert [{:decode, ^context}] = RecordingCodec.contexts()
  end

  test "encode folds forward and decode folds in reverse" do
    context = SerializationContext.empty()

    assert {:ok, [encoded]} = PayloadCodec.encode([TagA, TagB], [payload()], context)
    assert encoded.data == "hiAB"

    assert {:ok, [decoded]} = PayloadCodec.decode([TagA, TagB], [encoded], context)
    assert decoded.data == "hiABba"
  end

  test "an error halts the chain" do
    context = SerializationContext.empty()

    assert {:error, :nope} = PayloadCodec.encode([Failing, RecordingCodec], [payload()], context)
    assert RecordingCodec.contexts() == []
  end

  test "an empty codec list is a passthrough" do
    context = SerializationContext.empty()

    assert {:ok, [unchanged]} = PayloadCodec.encode([], [payload()], context)
    assert unchanged == payload()
  end
end
