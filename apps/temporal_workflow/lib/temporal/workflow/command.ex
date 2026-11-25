defmodule Temporal.Workflow.Command do
  @moduledoc false

  alias Temporal.Common.{Duration, FailureConverter, RetryPolicy}
  alias Temporal.Common.SearchAttributes, as: SearchAttributeConverter
  alias Temporal.Workflow.Codec
  alias Temporal.Api.Command.V1

  alias Temporal.Api.Common.V1.{
    ActivityType,
    Memo,
    WorkflowExecution,
    WorkflowType
  }

  alias Temporal.Api.Taskqueue.V1.TaskQueue

  def activity(codec, id, activity_type, args, task_queue, options) do
    validate_activity_options!(options)

    codec = Codec.for_activity(codec, id, activity_type, task_queue)

    attrs = %V1.ScheduleActivityTaskCommandAttributes{
      activity_id: id,
      activity_type: %ActivityType{name: activity_type},
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      header: header(codec, Keyword.get(options, :headers)),
      input: Codec.encode(codec, args),
      schedule_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_close_timeout)),
      schedule_to_start_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_start_timeout)),
      start_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :start_to_close_timeout, {10, :minute})),
      heartbeat_timeout: Duration.to_proto(Keyword.get(options, :heartbeat_timeout)),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      request_eager_execution: Keyword.get(options, :eager, false),
      use_workflow_build_id: Keyword.get(options, :use_workflow_build_id, false),
      priority: Keyword.get(options, :priority)
    }

    command(
      :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      :schedule_activity_task_command_attributes,
      attrs,
      options
    )
  end

  @doc """
  Validates Activity options that constrain each other.

  Eager Activity dispatch returns the Activity Task inline with the Workflow Task response, so the
  responding Worker is the one that must run it. That is only possible on the Workflow's own Task
  Queue.
  """
  def validate_activity_options!(options, workflow_task_queue \\ nil) do
    if Keyword.get(options, :eager, false) == true do
      task_queue = Keyword.get(options, :task_queue, workflow_task_queue)

      if not is_nil(workflow_task_queue) and
           to_string(task_queue) != to_string(workflow_task_queue) do
        raise ArgumentError,
              "unsupported option :eager: eager Activity execution requires the Workflow's own " <>
                "Task Queue (#{inspect(workflow_task_queue)}), got: #{inspect(task_queue)}"
      end
    end

    :ok
  end

  def cancel_activity(scheduled_event_id) do
    attrs = %V1.RequestCancelActivityTaskCommandAttributes{scheduled_event_id: scheduled_event_id}

    command(
      :COMMAND_TYPE_REQUEST_CANCEL_ACTIVITY_TASK,
      :request_cancel_activity_task_command_attributes,
      attrs
    )
  end

  def timer(id, duration, options \\ []) do
    attrs = %V1.StartTimerCommandAttributes{
      timer_id: id,
      start_to_fire_timeout: Duration.to_proto(duration)
    }

    command(:COMMAND_TYPE_START_TIMER, :start_timer_command_attributes, attrs, options)
  end

  def cancel_timer(id) do
    attrs = %V1.CancelTimerCommandAttributes{timer_id: id}
    command(:COMMAND_TYPE_CANCEL_TIMER, :cancel_timer_command_attributes, attrs)
  end

  def marker(codec, name, id, data, options \\ []) do
    details =
      %{
        "id" => Codec.encode(codec, [id]),
        "data" => Codec.encode(codec, [data])
      }
      |> put_failure_details(codec, Keyword.get(options, :failure))

    attrs = %V1.RecordMarkerCommandAttributes{
      marker_name: name,
      details: details,
      header: header(codec, Keyword.get(options, :headers))
    }

    command(:COMMAND_TYPE_RECORD_MARKER, :record_marker_command_attributes, attrs)
  end

  defp presence(nil), do: nil
  defp presence(""), do: nil
  defp presence(value), do: value

  defp put_failure_details(details, _codec, nil), do: details

  # Failure protobuf bytes bypass converters that require UTF-8 payloads.
  defp put_failure_details(details, codec, %Temporal.Api.Failure.V1.Failure{} = failure) do
    Map.put(details, "failure", Codec.encode(codec, [Protobuf.encode(failure)]))
  end

  def child(codec, id, workflow_type, args, task_queue, options) do
    codec =
      Codec.for_child(codec,
        workflow_id: id,
        workflow_type: workflow_type,
        task_queue: task_queue,
        namespace: presence(Keyword.get(options, :namespace))
      )

    attrs = %V1.StartChildWorkflowExecutionCommandAttributes{
      namespace: Keyword.get(options, :namespace, ""),
      workflow_id: id,
      workflow_type: %WorkflowType{name: workflow_type},
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      input: Codec.encode(codec, args),
      workflow_execution_timeout: Duration.to_proto(Keyword.get(options, :execution_timeout)),
      workflow_run_timeout: Duration.to_proto(Keyword.get(options, :run_timeout)),
      workflow_task_timeout: Duration.to_proto(Keyword.get(options, :task_timeout)),
      parent_close_policy:
        Keyword.get(options, :parent_close_policy, :PARENT_CLOSE_POLICY_TERMINATE),
      workflow_id_reuse_policy:
        Keyword.get(options, :id_reuse_policy, :WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      cron_schedule: Keyword.get(options, :cron_schedule, ""),
      header: header(codec, Keyword.get(options, :headers)),
      memo: memo(codec, Keyword.get(options, :memo)),
      search_attributes: search_attributes(codec, Keyword.get(options, :search_attributes)),
      priority: Keyword.get(options, :priority),
      versioning_override:
        Temporal.Common.VersioningOverride.to_proto(Keyword.get(options, :versioning_override))
    }

    command(
      :COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION,
      :start_child_workflow_execution_command_attributes,
      attrs,
      options
    )
  end

  def signal_external(codec, handle, signal, args, options) do
    codec = Codec.for_external(codec, handle.workflow_id, presence(handle.run_id))

    attrs = %V1.SignalExternalWorkflowExecutionCommandAttributes{
      namespace: handle.namespace || Keyword.get(options, :namespace, ""),
      execution: %WorkflowExecution{workflow_id: handle.workflow_id, run_id: handle.run_id || ""},
      signal_name: to_string(signal),
      input: Codec.encode(codec, args),
      control: Keyword.get(options, :control, ""),
      child_workflow_only: Keyword.get(options, :child_workflow_only, false),
      header: header(codec, Keyword.get(options, :headers))
    }

    command(
      :COMMAND_TYPE_SIGNAL_EXTERNAL_WORKFLOW_EXECUTION,
      :signal_external_workflow_execution_command_attributes,
      attrs
    )
  end

  def cancel_external(handle, options) do
    attrs = %V1.RequestCancelExternalWorkflowExecutionCommandAttributes{
      namespace: handle.namespace || Keyword.get(options, :namespace, ""),
      workflow_id: handle.workflow_id,
      run_id: handle.run_id || "",
      control: Keyword.get(options, :control, ""),
      child_workflow_only: Keyword.get(options, :child_workflow_only, false),
      reason: Keyword.get(options, :reason, "")
    }

    command(
      :COMMAND_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION,
      :request_cancel_external_workflow_execution_command_attributes,
      attrs
    )
  end

  def nexus(codec, endpoint, service, operation, input, options) do
    codec = Codec.for_nexus(codec, endpoint, service, operation)

    attrs = %V1.ScheduleNexusOperationCommandAttributes{
      endpoint: endpoint,
      service: service,
      operation: operation,
      input: nexus_input(codec, input),
      schedule_to_close_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_close_timeout)),
      schedule_to_start_timeout:
        Duration.to_proto(Keyword.get(options, :schedule_to_start_timeout)),
      start_to_close_timeout: Duration.to_proto(Keyword.get(options, :start_to_close_timeout)),
      nexus_header: Temporal.Common.NexusHeader.normalize(Keyword.get(options, :headers))
    }

    command(
      :COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION,
      :schedule_nexus_operation_command_attributes,
      attrs,
      options
    )
  end

  # A system envelope is already the wire form the server reads; converting or codec-encoding it
  # would hide the request from the server it is addressed to.
  defp nexus_input(codec, input) do
    if Temporal.Workflow.SystemNexus.system_payload?(input),
      do: input,
      else: Codec.encode_one(codec, input)
  end

  def cancel_nexus(scheduled_event_id) do
    attrs = %V1.RequestCancelNexusOperationCommandAttributes{
      scheduled_event_id: scheduled_event_id
    }

    command(
      :COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION,
      :request_cancel_nexus_operation_command_attributes,
      attrs
    )
  end

  def protocol_message(message_id) do
    attrs = %V1.ProtocolMessageCommandAttributes{message_id: message_id}
    command(:COMMAND_TYPE_PROTOCOL_MESSAGE, :protocol_message_command_attributes, attrs)
  end

  def complete(codec, result) do
    attrs = %V1.CompleteWorkflowExecutionCommandAttributes{
      result: Codec.encode(codec, [result])
    }

    command(
      :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
      :complete_workflow_execution_command_attributes,
      attrs
    )
  end

  def fail(codec, error, stacktrace) do
    attrs = %V1.FailWorkflowExecutionCommandAttributes{
      failure: FailureConverter.to_failure(error, stacktrace, codec)
    }

    command(
      :COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION,
      :fail_workflow_execution_command_attributes,
      attrs
    )
  end

  def cancel_workflow(codec, details) do
    attrs = %V1.CancelWorkflowExecutionCommandAttributes{details: Codec.encode(codec, details)}

    command(
      :COMMAND_TYPE_CANCEL_WORKFLOW_EXECUTION,
      :cancel_workflow_execution_command_attributes,
      attrs
    )
  end

  def continue_as_new(codec, workflow_type, task_queue, args, options) do
    attrs = %V1.ContinueAsNewWorkflowExecutionCommandAttributes{
      workflow_type: %WorkflowType{name: Keyword.get(options, :workflow_type, workflow_type)},
      task_queue: %TaskQueue{
        name: Keyword.get(options, :task_queue, task_queue),
        kind: :TASK_QUEUE_KIND_NORMAL
      },
      input: Codec.encode(codec, args),
      workflow_run_timeout: Duration.to_proto(Keyword.get(options, :run_timeout)),
      workflow_task_timeout: Duration.to_proto(Keyword.get(options, :task_timeout)),
      backoff_start_interval: Duration.to_proto(Keyword.get(options, :backoff)),
      retry_policy: RetryPolicy.to_proto(Keyword.get(options, :retry_policy)),
      header: header(codec, Keyword.get(options, :headers)),
      memo: memo(codec, Keyword.get(options, :memo)),
      search_attributes: search_attributes(codec, Keyword.get(options, :search_attributes)),
      initial_versioning_behavior:
        Keyword.get(
          options,
          :versioning_behavior,
          :CONTINUE_AS_NEW_VERSIONING_BEHAVIOR_UNSPECIFIED
        )
    }

    command(
      :COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION,
      :continue_as_new_workflow_execution_command_attributes,
      attrs
    )
  end

  def upsert_search_attributes(codec, values) do
    attrs = %V1.UpsertWorkflowSearchAttributesCommandAttributes{
      search_attributes: search_attributes(codec, values)
    }

    command(
      :COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
      :upsert_workflow_search_attributes_command_attributes,
      attrs
    )
  end

  def upsert_memo(codec, values) do
    attrs = %V1.ModifyWorkflowPropertiesCommandAttributes{upserted_memo: memo(codec, values)}

    command(
      :COMMAND_TYPE_MODIFY_WORKFLOW_PROPERTIES,
      :modify_workflow_properties_command_attributes,
      attrs
    )
  end

  defp command(type, field, attrs, options \\ []) do
    %V1.Command{
      command_type: type,
      attributes: {field, attrs},
      user_metadata: user_metadata(options)
    }
  end

  # User metadata is JSON because the server renders it without a codec key.
  defp user_metadata(options) do
    summary = Keyword.get(options, :summary)
    details = Keyword.get(options, :details)

    if is_nil(summary) and is_nil(details) do
      nil
    else
      %Temporal.Api.Sdk.V1.UserMetadata{
        summary: display_payload(summary),
        details: display_payload(details)
      }
    end
  end

  defp display_payload(nil), do: nil

  defp display_payload(value),
    do: Temporal.Common.DataConverter.encode_one!(Temporal.Common.DataConverter.JSON, value)

  defp header(codec, values), do: Temporal.Common.Payloads.header(values, codec)

  defp memo(_codec, nil), do: nil

  defp memo(codec, values) do
    %Memo{
      fields:
        Map.new(values, fn {key, value} ->
          {to_string(key), Codec.encode_one(codec, value)}
        end)
    }
  end

  defp search_attributes(_codec, values), do: SearchAttributeConverter.to_proto(values)
end
