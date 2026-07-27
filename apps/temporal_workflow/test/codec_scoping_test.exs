defmodule Temporal.Workflow.CodecScopingTest do
  @moduledoc """
  The serialization context a payload is encoded under must match the one it is decoded under.

  A codec that selects its key from the payload's identity — an encryption codec keyed per Activity,
  say — is only usable if both sides agree on what that identity is. The Workflow Runtime used a
  single Workflow-level context for everything, so Activity results were written by the Activity
  worker under the Activity's identity and read back under the Workflow's: encrypt with one key,
  decrypt with another.
  """

  use ExUnit.Case, async: true

  alias Temporal.Common.SerializationContext
  alias Temporal.Workflow.Codec

  defmodule Recorder do
    @moduledoc false
    @behaviour Temporal.Common.PayloadCodec

    @impl true
    def encode(payloads, context) do
      send(self(), {:context, context})
      {:ok, payloads}
    end

    @impl true
    def decode(payloads, context) do
      send(self(), {:context, context})
      {:ok, payloads}
    end
  end

  defp codec do
    %Codec{
      serialization_context:
        SerializationContext.new(
          namespace: "ns",
          workflow_id: "wf-1",
          workflow_type: "MyWorkflow",
          run_id: "run-1",
          task_queue: "tq"
        )
    }
  end

  describe "for_activity/4" do
    test "refines the Workflow context rather than replacing it" do
      scoped = Codec.for_activity(codec(), "activity-1", "charge", "tq")
      context = scoped.serialization_context

      assert context.workflow_id == "wf-1"
      assert context.run_id == "run-1"
      assert context.namespace == "ns"
      assert context.activity_id == "activity-1"
      assert context.activity_type == "charge"
    end

    test "matches the context the Activity worker builds for the same Activity" do
      workflow_side =
        Codec.encode(
          %{
            Codec.for_activity(codec(), "activity-1", "charge", "tq")
            | payload_codecs: [Recorder]
          },
          [:value]
        )

      _ = workflow_side
      assert_received {:context, from_workflow}

      connection =
        Temporal.Client.Connection.with_serialization_context(
          %Temporal.Client.Connection{
            channel: nil,
            target: "t",
            namespace: "ns",
            identity: "i",
            payload_codecs: [Recorder]
          },
          workflow_id: "wf-1",
          run_id: "run-1",
          workflow_type: "MyWorkflow",
          activity_id: "activity-1",
          activity_type: "charge",
          task_queue: "tq"
        )

      Temporal.Client.Connection.encode(connection, [:value])
      assert_received {:context, from_activity}

      assert from_workflow == from_activity
    end
  end

  describe "for_child/2" do
    test "does not leak the parent's identity into the child" do
      scoped = Codec.for_child(codec(), workflow_id: "child-1", workflow_type: "ChildWorkflow")
      context = scoped.serialization_context

      assert context.workflow_id == "child-1"
      assert context.workflow_type == "ChildWorkflow"
      assert context.run_id == nil
      assert context.namespace == "ns"
    end

    test "an explicit namespace wins over the parent's" do
      scoped = Codec.for_child(codec(), workflow_id: "child-1", namespace: "other")

      assert scoped.serialization_context.namespace == "other"
    end
  end

  describe "for_external/3" do
    test "identifies the target Workflow, not this one" do
      context = Codec.for_external(codec(), "other-wf", "other-run").serialization_context

      assert context.workflow_id == "other-wf"
      assert context.run_id == "other-run"
      assert context.workflow_type == nil
    end
  end

  describe "for_nexus/4" do
    test "adds the operation's identity to the Workflow's" do
      context = Codec.for_nexus(codec(), "endpoint", "svc", "op").serialization_context

      assert context.nexus_endpoint == "endpoint"
      assert context.nexus_service == "svc"
      assert context.nexus_operation == "op"
      assert context.workflow_id == "wf-1"
    end
  end

  describe "scoped/2" do
    test "a nil never clears what the base established" do
      context = Codec.scoped(codec(), activity_id: "a-1", run_id: nil).serialization_context

      assert context.run_id == "run-1"
      assert context.activity_id == "a-1"
    end

    test "the data converter and codec chain are carried through unchanged" do
      base = %{codec() | payload_codecs: [SomeCodec], data_converter: SomeConverter}
      scoped = Codec.for_activity(base, "a-1", "charge", "tq")

      assert scoped.payload_codecs == [SomeCodec]
      assert scoped.data_converter == SomeConverter
    end
  end
end
