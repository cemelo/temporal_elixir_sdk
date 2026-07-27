defmodule Temporal.Proto do
  @moduledoc """
  Access point for the generated Temporal API protobuf modules.

  `scripts/gen_protos.sh` generates the modules from pinned releases of
  [temporalio/api](https://github.com/temporalio/api) and
  [temporalio/api-cloud](https://github.com/temporalio/api-cloud). They retain Temporal's
  canonical protobuf namespaces (`Temporal.Api.*`). This application keeps protocol types
  isolated from SDK policy, matching the TypeScript SDK's proto package.
  """

  @workflow_service Temporal.Api.Workflowservice.V1.WorkflowService.Stub
  @operator_service Temporal.Api.Operatorservice.V1.OperatorService.Stub

  def workflow_service, do: @workflow_service
  def operator_service, do: @operator_service

  @doc "Returns true when `value` is a generated protobuf message struct."
  def message?(%module{}) do
    function_exported?(module, :__message_props__, 0) or
      function_exported?(module, :__message_props__, 1)
  end

  def message?(_), do: false
end
