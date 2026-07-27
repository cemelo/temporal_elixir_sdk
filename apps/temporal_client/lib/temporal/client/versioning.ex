defmodule Temporal.Client.Versioning do
  @moduledoc """
  Raw access to Worker Build ID compatibility, versioning rules, deployment, and reachability RPCs.

  `Temporal.Client.Deployment` is the high-level API for Worker Deployments and routing; prefer it.
  This module stays as an allowlisted escape hatch for the RPCs that have no high-level shape yet —
  chiefly the legacy Build ID compatibility sets and versioning rules.
  """

  alias Temporal.Client.Service

  @operations ~w(
    update_worker_build_id_compatibility get_worker_build_id_compatibility
    update_worker_versioning_rules get_worker_versioning_rules get_worker_task_reachability
    describe_deployment describe_worker_deployment_version list_deployments
    get_deployment_reachability get_current_deployment set_current_deployment
    set_worker_deployment_current_version describe_worker_deployment delete_worker_deployment
    delete_worker_deployment_version set_worker_deployment_ramping_version list_worker_deployments
    create_worker_deployment create_worker_deployment_version update_worker_deployment_version_metadata
  )a

  def rpc(connection, operation, request, options \\ []) when operation in @operations do
    Service.rpc(connection, :workflow, operation, request, options)
  end

  def operations, do: @operations
end
