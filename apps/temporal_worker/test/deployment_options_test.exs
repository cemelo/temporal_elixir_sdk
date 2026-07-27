defmodule Temporal.Worker.DeploymentOptionsTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.DeploymentOptions

  defmodule PinnedWorkflow do
    @moduledoc false
  end

  describe "new!/1" do
    test "nil stays nil, so Workers without deployments are untouched" do
      assert DeploymentOptions.new!(nil) == nil
    end

    test "builds a valid versioned configuration" do
      assert %DeploymentOptions{
               deployment_name: "payments",
               build_id: "2026-07-25",
               use_worker_versioning: true,
               default_versioning_behavior: :pinned
             } =
               DeploymentOptions.new!(
                 deployment_name: "payments",
                 build_id: "2026-07-25",
                 use_worker_versioning: true,
                 default_versioning_behavior: :pinned
               )
    end

    test "an unversioned Worker needs no name or build id" do
      assert %DeploymentOptions{use_worker_versioning: false} = DeploymentOptions.new!([])
    end

    test "rejects unknown keys instead of silently ignoring them" do
      assert_raise ArgumentError, ~r/unknown keys: \[:deploymnet_name\]/, fn ->
        DeploymentOptions.new!(deploymnet_name: "typo")
      end
    end
  end

  describe "validation" do
    test "versioning requires a deployment name" do
      assert_raise ArgumentError, ~r/requires both :deployment_name and :build_id/, fn ->
        DeploymentOptions.new!(use_worker_versioning: true, build_id: "b")
      end
    end

    test "versioning requires a build id" do
      assert_raise ArgumentError, ~r/requires both :deployment_name and :build_id/, fn ->
        DeploymentOptions.new!(use_worker_versioning: true, deployment_name: "d")
      end
    end

    test "an empty-string name is as bad as a missing one" do
      assert_raise ArgumentError, ~r/requires both/, fn ->
        DeploymentOptions.new!(
          use_worker_versioning: true,
          deployment_name: "   ",
          build_id: "b"
        )
      end
    end

    test "a behaviour without versioning is rejected rather than silently ignored" do
      assert_raise ArgumentError, ~r/would silently do nothing/, fn ->
        DeploymentOptions.new!(default_versioning_behavior: :pinned)
      end
    end

    test "rejects an unknown behaviour" do
      assert_raise ArgumentError, ~r/must be one of/, fn ->
        DeploymentOptions.new!(default_versioning_behavior: :sometimes)
      end
    end

    test "rejects the reserved separator in a deployment name" do
      assert_raise ArgumentError, ~r/reserves as the deployment-name separator/, fn ->
        DeploymentOptions.new!(deployment_name: "team.payments")
      end
    end

    test "rejects the reserved separator in a build id" do
      assert_raise ArgumentError, ~r/reserves as the deployment-name separator/, fn ->
        DeploymentOptions.new!(build_id: "1.0.0")
      end
    end

    test "rejects a non-string name" do
      assert_raise ArgumentError, ~r/must be a string/, fn ->
        DeploymentOptions.new!(deployment_name: :payments)
      end
    end
  end

  describe "to_proto/1" do
    test "nil stays nil" do
      assert DeploymentOptions.to_proto(nil) == nil
    end

    test "a versioned Worker reports VERSIONED mode" do
      proto =
        DeploymentOptions.new!(
          deployment_name: "payments",
          build_id: "b1",
          use_worker_versioning: true
        )
        |> DeploymentOptions.to_proto()

      assert proto.deployment_name == "payments"
      assert proto.build_id == "b1"
      assert proto.worker_versioning_mode == :WORKER_VERSIONING_MODE_VERSIONED
    end

    test "an unversioned Worker reports UNVERSIONED mode" do
      proto = DeploymentOptions.new!([]) |> DeploymentOptions.to_proto()

      assert proto.worker_versioning_mode == :WORKER_VERSIONING_MODE_UNVERSIONED
      assert proto.deployment_name == ""
    end
  end

  describe "resolve_behavior!/3" do
    setup do
      {:ok,
       versioned:
         DeploymentOptions.new!(
           deployment_name: "payments",
           build_id: "b1",
           use_worker_versioning: true,
           default_versioning_behavior: :auto_upgrade
         )}
    end

    test "a Workflow declaration wins over the default", %{versioned: options} do
      assert DeploymentOptions.resolve_behavior!(options, :pinned, PinnedWorkflow) ==
               :VERSIONING_BEHAVIOR_PINNED
    end

    test "falls back to the Worker default", %{versioned: options} do
      assert DeploymentOptions.resolve_behavior!(options, nil, PinnedWorkflow) ==
               :VERSIONING_BEHAVIOR_AUTO_UPGRADE
    end

    test "raises when versioning is on and nothing supplies a behaviour" do
      options =
        DeploymentOptions.new!(
          deployment_name: "payments",
          build_id: "b1",
          use_worker_versioning: true
        )

      assert_raise ArgumentError, ~r/has no versioning behaviour/, fn ->
        DeploymentOptions.resolve_behavior!(options, nil, PinnedWorkflow)
      end
    end

    test "without versioning, an undeclared behaviour is simply unspecified" do
      assert DeploymentOptions.resolve_behavior!(DeploymentOptions.new!([]), nil, PinnedWorkflow) ==
               :VERSIONING_BEHAVIOR_UNSPECIFIED
    end

    test "without versioning, even a DECLARED behaviour is unspecified" do
      assert DeploymentOptions.resolve_behavior!(
               DeploymentOptions.new!([]),
               :pinned,
               PinnedWorkflow
             ) == :VERSIONING_BEHAVIOR_UNSPECIFIED
    end

    test "no deployment options at all is unspecified" do
      assert DeploymentOptions.resolve_behavior!(nil, nil, PinnedWorkflow) ==
               :VERSIONING_BEHAVIOR_UNSPECIFIED
    end
  end
end
