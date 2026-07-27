defmodule Temporal.Common.SerializationContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Common.SerializationContext

  test "empty/0 has every field nil" do
    context = SerializationContext.empty()

    assert context.namespace == nil
    assert context.workflow_id == nil
    assert context.workflow_type == nil
    assert context.run_id == nil
    assert context.activity_id == nil
    assert context.activity_type == nil
    assert context.task_queue == nil
    assert context.is_local? == nil
  end

  describe "is_local?" do
    test "is a field a call site can set and a codec can read" do
      context = SerializationContext.new(activity_id: "act-1", is_local?: true)

      assert context.is_local? == true
    end

    test "merge/2 layers false over the base, because false is a value and not an absence" do
      base = SerializationContext.new(namespace: "ns", is_local?: true)

      assert SerializationContext.merge(base, is_local?: false).is_local? == false
      assert SerializationContext.merge(base, activity_id: "act-1").is_local? == true
    end
  end

  test "new/1 builds from a keyword list" do
    context = SerializationContext.new(namespace: "ns", workflow_id: "wf-1")

    assert context.namespace == "ns"
    assert context.workflow_id == "wf-1"
    assert context.run_id == nil
  end

  test "new/1 builds from a map and ignores unknown keys" do
    context = SerializationContext.new(%{namespace: "ns", nonsense: "x"})

    assert context.namespace == "ns"
    refute Map.has_key?(context, :nonsense)
  end

  test "new/1 is idempotent on an existing context" do
    context = SerializationContext.new(namespace: "ns")

    assert SerializationContext.new(context) == context
  end

  describe "merge/2" do
    test "layers fields over a base, keeping what the base already knew" do
      base = SerializationContext.new(namespace: "ns", workflow_id: "wf-1")
      merged = SerializationContext.merge(base, activity_id: "act-1")

      assert merged.namespace == "ns"
      assert merged.workflow_id == "wf-1"
      assert merged.activity_id == "act-1"
    end

    test "a nil never clears a field the base set" do
      base = SerializationContext.new(namespace: "ns", workflow_id: "wf-1")
      merged = SerializationContext.merge(base, workflow_id: nil, activity_id: "act-1")

      assert merged.workflow_id == "wf-1"
      assert merged.activity_id == "act-1"
    end

    test "a present value overrides the base" do
      base = SerializationContext.new(workflow_id: "wf-1")

      assert SerializationContext.merge(base, workflow_id: "wf-2").workflow_id == "wf-2"
    end

    test "ignores unknown keys" do
      merged = SerializationContext.merge(SerializationContext.empty(), %{nonsense: "x"})

      refute Map.has_key?(merged, :nonsense)
    end
  end
end
