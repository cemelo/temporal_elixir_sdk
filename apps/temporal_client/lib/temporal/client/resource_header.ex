defmodule Temporal.Client.ResourceHeader do
  @moduledoc """
  The `temporal-resource-id` gRPC header.

  The Temporal API annotates each RPC with the resource it acts on — a Workflow, a standalone
  Activity, a Schedule — and asks clients to send that as a header, so a proxy or gateway can
  route or authorize a request without parsing its body. This derives the value from the request,
  following the API's annotations:

    * `workflow:<workflow id>` for Workflow RPCs,
    * `activity:<activity id>` for standalone Activity RPCs,
    * `nexus-operation:<operation id>` for standalone Nexus operation RPCs,
    * `schedule:<schedule id>` and `batch:<job id>`,
    * `worker:<instance key>` for `DescribeWorker`, and
    * the request's own `resource_id` field, verbatim, wherever a request has one — task
      completions, heartbeats and the standalone Activity operator commands.

  A request that names no resource, or whose identifying field is empty, gets no header.
  """

  @header "temporal-resource-id"

  # RPC => {prefix, path into the request}.
  @templates %{
    start_workflow_execution: {"workflow", [:workflow_id]},
    signal_with_start_workflow_execution: {"workflow", [:workflow_id]},
    pause_workflow_execution: {"workflow", [:workflow_id]},
    unpause_workflow_execution: {"workflow", [:workflow_id]},
    signal_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    request_cancel_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    terminate_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    reset_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    delete_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    update_workflow_execution: {"workflow", [:workflow_execution, :workflow_id]},
    update_workflow_execution_options: {"workflow", [:workflow_execution, :workflow_id]},
    query_workflow: {"workflow", [:execution, :workflow_id]},
    describe_workflow_execution: {"workflow", [:execution, :workflow_id]},
    get_workflow_execution_history: {"workflow", [:execution, :workflow_id]},
    get_workflow_execution_history_reverse: {"workflow", [:execution, :workflow_id]},
    reset_sticky_task_queue: {"workflow", [:execution, :workflow_id]},
    pause_activity: {"workflow", [:execution, :workflow_id]},
    unpause_activity: {"workflow", [:execution, :workflow_id]},
    reset_activity: {"workflow", [:execution, :workflow_id]},
    update_activity_options: {"workflow", [:execution, :workflow_id]},
    poll_workflow_execution_update:
      {"workflow", [:update_ref, :workflow_execution, :workflow_id]},
    start_activity_execution: {"activity", [:activity_id]},
    describe_activity_execution: {"activity", [:activity_id]},
    poll_activity_execution: {"activity", [:activity_id]},
    request_cancel_activity_execution: {"activity", [:activity_id]},
    terminate_activity_execution: {"activity", [:activity_id]},
    delete_activity_execution: {"activity", [:activity_id]},
    start_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    describe_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    poll_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    request_cancel_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    terminate_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    delete_nexus_operation_execution: {"nexus-operation", [:operation_id]},
    create_schedule: {"schedule", [:schedule_id]},
    describe_schedule: {"schedule", [:schedule_id]},
    update_schedule: {"schedule", [:schedule_id]},
    patch_schedule: {"schedule", [:schedule_id]},
    delete_schedule: {"schedule", [:schedule_id]},
    list_schedule_matching_times: {"schedule", [:schedule_id]},
    start_batch_operation: {"batch", [:job_id]},
    stop_batch_operation: {"batch", [:job_id]},
    describe_batch_operation: {"batch", [:job_id]},
    describe_worker: {"worker", [:worker_instance_key]}
  }

  @doc "The header's name."
  @spec name() :: String.t()
  def name, do: @header

  @doc """
  The header value for `rpc` given its request, or `nil` when the request names no resource.
  """
  @spec value(atom(), term()) :: String.t() | nil
  def value(rpc, request) when is_map(request) do
    case Map.get(request, :resource_id) do
      resource_id when is_binary(resource_id) and resource_id != "" ->
        resource_id

      _none ->
        case Map.get(@templates, rpc) do
          {prefix, path} ->
            case dig(request, path) do
              id when is_binary(id) and id != "" -> prefix <> ":" <> id
              _missing -> nil
            end

          nil ->
            nil
        end
    end
  end

  def value(_rpc, _request), do: nil

  @doc """
  Adds the header to a call's `:metadata` option, unless the caller already set one.
  """
  @spec put(keyword(), atom(), term()) :: keyword()
  def put(options, rpc, request) do
    metadata = Map.new(Keyword.get(options, :metadata, %{}))

    case {Map.has_key?(metadata, @header), value(rpc, request)} do
      {false, value} when is_binary(value) ->
        Keyword.put(options, :metadata, Map.put(metadata, @header, value))

      _unchanged ->
        options
    end
  end

  defp dig(value, []), do: value
  defp dig(%{} = map, [key | rest]), do: dig(Map.get(map, key), rest)
  defp dig(_other, _path), do: nil
end
