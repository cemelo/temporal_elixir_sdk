defmodule Temporal.Workflow.ChildVersioningOverrideTest do
  use ExUnit.Case, async: true

  alias Temporal.Workflow.{Codec, Command}

  defp child(options) do
    codec = Codec.from_options(namespace: "default", workflow_id: "parent")
    command = Command.child(codec, "child-1", "ChildWorkflow", [], "queue", options)
    {:start_child_workflow_execution_command_attributes, attributes} = command.attributes
    attributes
  end

  test "a child carries no override unless asked" do
    assert child([]).versioning_override == nil
  end

  test "a child can be routed once, independently of its parent" do
    override = child(versioning_override: {:one_time, deployment_name: "orders", build_id: "v42"})

    assert {:one_time,
            %{target_deployment_version: %{deployment_name: "orders", build_id: "v42"}}} =
             override.versioning_override.override
  end

  test "a child can be pinned or set to auto-upgrade" do
    assert {:pinned, %{behavior: :PINNED_OVERRIDE_BEHAVIOR_PINNED}} =
             child(versioning_override: {:pinned, deployment_name: "orders", build_id: "v42"}).versioning_override.override

    assert child(versioning_override: :auto_upgrade).versioning_override.override ==
             {:auto_upgrade, true}
  end
end
