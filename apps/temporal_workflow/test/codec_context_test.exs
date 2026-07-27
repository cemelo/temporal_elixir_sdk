defmodule Temporal.Workflow.CodecContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.Test.RecordingCodec
  alias Temporal.Workflow.Codec

  setup do
    RecordingCodec.reset()
    :ok
  end

  test "from_options/1 populates the serialization context" do
    codec =
      Codec.from_options(
        payload_codecs: [RecordingCodec],
        namespace: "ns-1",
        workflow_id: "wf-1",
        workflow_type: "MyWorkflow",
        run_id: "r-1",
        task_queue: "tq-1"
      )

    assert codec.serialization_context.namespace == "ns-1"
    assert codec.serialization_context.workflow_id == "wf-1"
    assert codec.serialization_context.workflow_type == "MyWorkflow"
    assert codec.serialization_context.run_id == "r-1"
    assert codec.serialization_context.task_queue == "tq-1"
  end

  test "the context reaches the codec on encode" do
    codec = Codec.from_options(payload_codecs: [RecordingCodec], namespace: "ns-1")

    Codec.encode(codec, ["value"])

    assert [{:encode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
  end

  test "the context reaches the codec on decode" do
    codec = Codec.from_options(payload_codecs: [RecordingCodec], namespace: "ns-1")
    payloads = Codec.encode(codec, ["value"])
    RecordingCodec.reset()

    Codec.decode(codec, payloads)

    assert [{:decode, context}] = RecordingCodec.contexts()
    assert context.namespace == "ns-1"
  end

  test "missing options leave fields nil" do
    codec = Codec.from_options(payload_codecs: [RecordingCodec])

    assert codec.serialization_context.namespace == nil
    assert codec.serialization_context.workflow_id == nil
  end

  describe "data converter resolution" do
    test "resolves a shorthand atom to a converter module" do
      assert Codec.from_options(data_converter: :standard).data_converter ==
               Temporal.Common.DataConverter.Standard

      assert Codec.from_options(data_converter: :json).data_converter ==
               Temporal.Common.DataConverter.JSON
    end

    test "a resolved shorthand actually encodes" do
      codec = Codec.from_options(data_converter: :standard)

      assert %{payloads: [payload]} = Codec.encode(codec, ["value"])
      assert payload.metadata["encoding"] == "json/plain"
      assert Codec.decode(codec, Codec.encode(codec, ["value"])) == ["value"]
    end

    test "a module is passed through and the default stands" do
      assert Codec.from_options(data_converter: Temporal.Common.DataConverter.JSON).data_converter ==
               Temporal.Common.DataConverter.JSON

      assert Codec.from_options([]).data_converter == Temporal.Common.DataConverter.ErlangTerm
    end
  end
end
