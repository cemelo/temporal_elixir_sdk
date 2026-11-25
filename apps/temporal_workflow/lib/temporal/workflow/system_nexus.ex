defmodule Temporal.Workflow.SystemNexus do
  @moduledoc """
  Calls to the Temporal server made from Workflow code as Nexus operations.

  The server exposes a few of its own RPCs as Nexus operations on a built-in endpoint, so a
  Workflow can use them durably: the call is a Nexus operation in Event History, retried and
  replayed like any other. `Temporal.Workflow.signal_with_start/5` is built on this.

  ## Wire format

  The operation's input and result are not user values. They are the RPC's protobuf request and
  response messages, binary-encoded in a payload marked `binary/protobuf` with the message's full
  name and a `__temporal_system_payload` flag. The payload is never run through the payload codec
  chain or stored externally, because the server has to read it. The user values *inside* the
  request — Workflow arguments, Signal arguments, memo — are converted and codec-encoded as usual.
  """

  alias Temporal.Api.Common.V1.{Payload, WorkflowType}
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Common.{Duration, RetryPolicy, SearchAttributes, VersioningOverride}
  alias Temporal.Workflow.Codec

  @endpoint "__temporal_system"
  @workflow_service "temporal.api.workflowservice.v1.WorkflowService"
  @system_key "__temporal_system_payload"

  @doc "The built-in endpoint system operations are addressed to."
  @spec endpoint() :: String.t()
  def endpoint, do: @endpoint

  @doc "The Nexus service name of the Workflow service."
  @spec workflow_service() :: String.t()
  def workflow_service, do: @workflow_service

  @doc "Whether `payload` is a system envelope rather than a user value."
  @spec system_payload?(term()) :: boolean()
  def system_payload?(%Payload{metadata: %{@system_key => "true"}}), do: true
  def system_payload?(_other), do: false

  @doc "Wraps a protobuf message in the system envelope."
  @spec envelope(struct()) :: Payload.t()
  def envelope(%module{} = message) do
    %Payload{
      metadata: %{
        "encoding" => "binary/protobuf",
        "messageType" => module.full_name(),
        @system_key => "true"
      },
      data: module.encode(message)
    }
  end

  @doc "Reads a protobuf message of type `module` out of a system envelope."
  @spec open(Payload.t(), module()) :: struct()
  def open(%Payload{data: data}, module), do: module.decode(data)

  @signal_with_start_options [
    :id,
    :task_queue,
    :id_reuse_policy,
    :id_conflict_policy,
    :execution_timeout,
    :run_timeout,
    :task_timeout,
    :retry_policy,
    :cron_schedule,
    :memo,
    :search_attributes,
    :priority,
    :versioning_override,
    :start_delay,
    :user_metadata,
    :headers
  ]

  @doc false
  def signal_with_start_options, do: @signal_with_start_options

  @doc """
  Builds the `SignalWithStartWorkflowExecution` request a Workflow sends.

  The namespace is always the calling Workflow's, and the Task Queue defaults to it. The request
  carries no identity, request id or links: the server fills those in from the Nexus operation.
  """
  @spec signal_with_start_request(
          Codec.t(),
          map(),
          String.t(),
          [term()],
          String.t(),
          [term()],
          keyword()
        ) ::
          WS.SignalWithStartWorkflowExecutionRequest.t()
  def signal_with_start_request(codec, caller, workflow_type, args, signal, signal_args, options) do
    case Keyword.keys(options) -- @signal_with_start_options do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "unsupported option(s) #{inspect(unknown)} for signal_with_start from a Workflow; " <>
                "expected #{inspect(@signal_with_start_options)}"
    end

    id = to_string(Keyword.fetch!(options, :id))
    task_queue = to_string(Keyword.get(options, :task_queue) || caller.task_queue)

    # Everything nested belongs to the Workflow being started, not to the caller.
    target =
      Codec.for_child(codec,
        workflow_id: id,
        workflow_type: workflow_type,
        task_queue: task_queue,
        namespace: caller.namespace
      )

    %WS.SignalWithStartWorkflowExecutionRequest{
      namespace: caller.namespace,
      workflow_id: id,
      workflow_type: %WorkflowType{name: workflow_type},
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      input: Codec.encode(target, args),
      signal_name: to_string(signal),
      signal_input: Codec.encode(target, signal_args),
      workflow_execution_timeout: Duration.to_proto(Keyword.get(options, :execution_timeout)),
      workflow_run_timeout: Duration.to_proto(Keyword.get(options, :run_timeout)),
      workflow_task_timeout: Duration.to_proto(Keyword.get(options, :task_timeout)),
      workflow_id_reuse_policy:
        Keyword.get(options, :id_reuse_policy, :WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE),
      workflow_id_conflict_policy:
        Keyword.get(options, :id_conflict_policy, :WORKFLOW_ID_CONFLICT_POLICY_UNSPECIFIED),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      cron_schedule: Keyword.get(options, :cron_schedule, ""),
      memo: memo(target, Keyword.get(options, :memo)),
      search_attributes: SearchAttributes.to_proto(Keyword.get(options, :search_attributes)),
      header: Temporal.Common.Payloads.header(Keyword.get(options, :headers), target),
      workflow_start_delay: Duration.to_proto(Keyword.get(options, :start_delay)),
      user_metadata: Keyword.get(options, :user_metadata),
      priority: Keyword.get(options, :priority),
      versioning_override: VersioningOverride.to_proto(Keyword.get(options, :versioning_override))
    }
  end

  defp memo(_codec, nil), do: nil

  defp memo(codec, values) do
    %Temporal.Api.Common.V1.Memo{
      fields:
        Map.new(values, fn {key, value} -> {to_string(key), Codec.encode_one(codec, value)} end)
    }
  end
end
