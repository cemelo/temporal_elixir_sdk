defmodule Temporal.Common.VersioningOverride do
  @moduledoc """
  Routes a Workflow to a Worker Deployment Version regardless of its usual versioning behaviour.

  Accepted wherever a Workflow is started — `Temporal.Client.Workflow.start/4` and
  `signal_with_start/6`, and `Temporal.Workflow.start_child/3`, where it takes precedence over
  the behaviour the child would inherit from its parent — as the `:versioning_override` option:

    * `{:pinned, deployment_name: "orders", build_id: "v42"}` — pin every Workflow Task to that
      Version.
    * `:auto_upgrade` — always run on the Deployment's current Version.
    * `{:one_time, deployment_name: "orders", build_id: "v42"}` — route Workflow Tasks to that
      Version until one completes there, then clear the override. The Workflow's normal
      versioning behaviour applies afterwards; it is not made pinned.
    * a `Temporal.Api.Workflow.V1.VersioningOverride`, passed through unchanged.

  The child and one-time forms need Temporal Server 1.32 or later and are experimental upstream.
  """

  alias Temporal.Api.Deployment.V1.WorkerDeploymentVersion
  alias Temporal.Api.Workflow.V1.VersioningOverride

  @type version :: [deployment_name: String.t(), build_id: String.t()] | map()
  @type t ::
          nil
          | :auto_upgrade
          | {:pinned, version()}
          | {:one_time, version()}
          | VersioningOverride.t()

  @doc "Converts an override to its protobuf form. `nil` stays `nil`."
  @spec to_proto(t()) :: nil | VersioningOverride.t()
  def to_proto(nil), do: nil
  def to_proto(%VersioningOverride{} = override), do: override
  def to_proto(:auto_upgrade), do: %VersioningOverride{override: {:auto_upgrade, true}}

  def to_proto({:pinned, version}) do
    %VersioningOverride{
      override:
        {:pinned,
         %VersioningOverride.PinnedOverride{
           behavior: :PINNED_OVERRIDE_BEHAVIOR_PINNED,
           version: version(version)
         }}
    }
  end

  def to_proto({:one_time, version}) do
    %VersioningOverride{
      override:
        {:one_time,
         %VersioningOverride.OneTimeOverride{target_deployment_version: version(version)}}
    }
  end

  def to_proto(other) do
    raise ArgumentError,
          "invalid :versioning_override #{inspect(other)}; expected :auto_upgrade, " <>
            "{:pinned, deployment_name: ..., build_id: ...}, " <>
            "{:one_time, deployment_name: ..., build_id: ...}, or a VersioningOverride"
  end

  defp version(%WorkerDeploymentVersion{} = version), do: version

  defp version(fields) when is_list(fields) or is_map(fields) do
    fields = Map.new(fields)
    name = Map.get(fields, :deployment_name)
    build_id = Map.get(fields, :build_id)

    unless is_binary(name) and name != "" and is_binary(build_id) and build_id != "" do
      raise ArgumentError,
            "a versioning override needs :deployment_name and :build_id, got: #{inspect(fields)}"
    end

    %WorkerDeploymentVersion{deployment_name: name, build_id: build_id}
  end

  defp version(other) do
    raise ArgumentError,
          "a versioning override needs :deployment_name and :build_id, got: #{inspect(other)}"
  end
end
