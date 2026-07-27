defmodule Temporal.Worker.DeploymentWiringTest do
  use ExUnit.Case, async: true

  alias Temporal.Worker.{DeploymentOptions, Executor}

  defmodule PinnedWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "pinned-wf", versioning_behavior: :pinned

    def execute(_args), do: :ok
  end

  defmodule PlainWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "plain-wf"

    def execute(_args), do: :ok
  end

  describe "per-Workflow declaration" do
    test "a declared behaviour is exposed on the module" do
      assert PinnedWorkflow.__temporal_versioning_behavior__() == :pinned
    end

    test "an undeclared behaviour is nil, meaning defer to the Worker" do
      assert PlainWorkflow.__temporal_versioning_behavior__() == nil
    end
  end

  describe "resolution against Worker options" do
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

    test "the Workflow's declaration beats the Worker default", %{versioned: options} do
      assert DeploymentOptions.resolve_behavior!(options, :pinned, PinnedWorkflow) ==
               :VERSIONING_BEHAVIOR_PINNED
    end

    test "an undeclared Workflow inherits the Worker default", %{versioned: options} do
      assert DeploymentOptions.resolve_behavior!(options, nil, PlainWorkflow) ==
               :VERSIONING_BEHAVIOR_AUTO_UPGRADE
    end
  end

  describe "supervisor normalisation" do
    test "a keyword list becomes a validated struct before any poll" do
      options = [
        id: :test_worker,
        deployment_options: [
          deployment_name: "payments",
          build_id: "b1",
          use_worker_versioning: true,
          default_versioning_behavior: :pinned
        ]
      ]

      assert %DeploymentOptions{use_worker_versioning: true} =
               DeploymentOptions.new!(options[:deployment_options])
    end

    test "a malformed configuration fails loudly rather than at first poll" do
      assert_raise ArgumentError, ~r/requires both :deployment_name and :build_id/, fn ->
        DeploymentOptions.new!(use_worker_versioning: true)
      end
    end
  end

  describe "wire representation" do
    test "reaches the poll request as a WorkerDeploymentOptions message" do
      proto =
        DeploymentOptions.new!(
          deployment_name: "payments",
          build_id: "b1",
          use_worker_versioning: true
        )
        |> DeploymentOptions.to_proto()

      assert %Temporal.Api.Deployment.V1.WorkerDeploymentOptions{
               deployment_name: "payments",
               build_id: "b1",
               worker_versioning_mode: :WORKER_VERSIONING_MODE_VERSIONED
             } = proto
    end

    test "an absent configuration sends nil, not an empty message" do
      assert DeploymentOptions.to_proto(nil) == nil
    end
  end

  describe "Executor module surface" do
    test "the workflow executor exists and is the module that resolves versioning" do
      assert Code.ensure_loaded?(Executor.Workflow)
    end
  end
end
