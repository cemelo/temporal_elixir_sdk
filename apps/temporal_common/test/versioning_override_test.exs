defmodule Temporal.Common.VersioningOverrideTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Deployment.V1.WorkerDeploymentVersion
  alias Temporal.Api.Workflow.V1.VersioningOverride, as: Proto
  alias Temporal.Common.VersioningOverride

  @version [deployment_name: "orders", build_id: "v42"]
  @proto_version %WorkerDeploymentVersion{deployment_name: "orders", build_id: "v42"}

  test "nil and a built override pass through" do
    assert VersioningOverride.to_proto(nil) == nil
    built = %Proto{override: {:auto_upgrade, true}}
    assert VersioningOverride.to_proto(built) == built
  end

  test "each form sets only the override oneof, leaving the deprecated fields unset" do
    assert VersioningOverride.to_proto(:auto_upgrade) == %Proto{override: {:auto_upgrade, true}}

    assert VersioningOverride.to_proto({:pinned, @version}) == %Proto{
             override:
               {:pinned,
                %Proto.PinnedOverride{
                  behavior: :PINNED_OVERRIDE_BEHAVIOR_PINNED,
                  version: @proto_version
                }}
           }

    assert VersioningOverride.to_proto({:one_time, Map.new(@version)}) == %Proto{
             override:
               {:one_time, %Proto.OneTimeOverride{target_deployment_version: @proto_version}}
           }
  end

  test "an incomplete version or an unknown form is refused" do
    assert_raise ArgumentError, ~r/needs :deployment_name and :build_id/, fn ->
      VersioningOverride.to_proto({:pinned, deployment_name: "orders"})
    end

    assert_raise ArgumentError, ~r/invalid :versioning_override/, fn ->
      VersioningOverride.to_proto(:pinned)
    end
  end
end
