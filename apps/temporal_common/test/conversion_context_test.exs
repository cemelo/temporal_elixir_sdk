defmodule Temporal.Common.ConversionContextTest do
  @moduledoc """
  `ConversionContext` is what every failure conversion and memo conversion in the SDK runs through,
  so the serialization context it hands the codec chain is the one those payloads are keyed by.
  """

  use ExUnit.Case, async: true

  alias Temporal.Common.{ConversionContext, DataConverter, SerializationContext}

  defmodule RecordingCodec do
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, context) do
      send(self(), {:encode_context, context})
      {:ok, payloads}
    end

    @impl true
    def decode(payloads, context) do
      send(self(), {:decode_context, context})
      {:ok, payloads}
    end
  end

  defp context(fields) do
    struct(
      %{
        __struct__: Temporal.Client.Connection,
        data_converter: DataConverter.ErlangTerm,
        payload_codecs: [RecordingCodec],
        serialization_context: nil,
        namespace: nil
      },
      fields
    )
  end

  describe "namespace" do
    test "reaches the codec even when no serialization context is set" do
      ConversionContext.encode(context(%{namespace: "ns-1"}), [:value])

      assert_received {:encode_context, %SerializationContext{namespace: "ns-1"}}
    end

    test "reaches the codec on decode too" do
      encoded = DataConverter.encode(DataConverter.ErlangTerm, [:value])
      ConversionContext.decode(context(%{namespace: "ns-1"}), encoded)

      assert_received {:decode_context, %SerializationContext{namespace: "ns-1"}}
    end

    test "is not overridable by a caller-supplied context" do
      ctx =
        context(%{
          namespace: "real-ns",
          serialization_context:
            SerializationContext.new(namespace: "attacker", workflow_id: "wf")
        })

      ConversionContext.encode(ctx, [:value])

      assert_received {:encode_context, recorded}
      assert recorded.namespace == "real-ns"
      assert recorded.workflow_id == "wf"
    end

    test "leaves a context that carries its own namespace alone" do
      codec = %{
        data_converter: DataConverter.ErlangTerm,
        payload_codecs: [RecordingCodec],
        serialization_context: SerializationContext.new(namespace: "wf-ns", workflow_id: "wf-1")
      }

      ConversionContext.encode(codec, [:value])

      assert_received {:encode_context, recorded}
      assert recorded.namespace == "wf-ns"
      assert recorded.workflow_id == "wf-1"
    end
  end

  describe "bare converter module" do
    test "is accepted and carries no codecs" do
      assert ConversionContext.data_converter(DataConverter.JSON) == DataConverter.JSON
      assert ConversionContext.payload_codecs(DataConverter.JSON) == []

      assert [%{"a" => 1}] =
               DataConverter.JSON
               |> ConversionContext.encode([%{"a" => 1}])
               |> then(&ConversionContext.decode(DataConverter.JSON, &1))
    end
  end
end
