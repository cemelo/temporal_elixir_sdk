defmodule Temporal.Workflow.History.Index do
  @moduledoc false

  alias Temporal.Workflow.{Codec, CommandSignature}

  defstruct start: nil,
            activities: %{},
            activity_event_ids: %{},
            timers: %{},
            children: %{},
            child_event_ids: %{},
            nexus: %{},
            nexus_event_ids: %{},
            external: %{},
            external_event_ids: %{},
            markers: %{},
            signals: [],
            cancellation: nil,
            cancellation_after_command_count: nil,
            updates: %{},
            update_order: [],
            external_delivery_order: [],
            event_command_counts: %{},
            command_signatures: [],
            command_count: 0,
            task_times: [],
            latest_task_started: nil,
            history_length: 0

  def build(events, %Codec{} = codec), do: append(%__MODULE__{}, events, codec)

  def append(%__MODULE__{} = index, events, %Codec{} = codec) do
    index = %{index | history_length: index.history_length + length(events)}

    Enum.reduce(events, index, fn event, current ->
      event
      |> index_event(current, codec)
      |> record_event_command_count(event)
    end)
  end

  def command_count_at(%__MODULE__{} = index, event_id)
      when is_integer(event_id) and event_id > 0 do
    case Map.fetch(index.event_command_counts, event_id) do
      {:ok, count} ->
        count

      :error ->
        Enum.reduce(index.event_command_counts, 0, fn {indexed_event_id, count}, current ->
          if indexed_event_id <= event_id, do: max(current, count), else: current
        end)
    end
  end

  def command_count_at(%__MODULE__{} = index, _event_id), do: index.command_count

  defp index_event(
         %{attributes: {:workflow_execution_started_event_attributes, attrs}} = event,
         index,
         _codec
       ) do
    %{index | start: {event, attrs}}
  end

  defp index_event(
         %{attributes: {:workflow_task_started_event_attributes, attrs}} = event,
         index,
         _codec
       ) do
    # Workflow time advances one Workflow Task at a time. Recording the command count in effect
    # when each task started lets the Runtime answer `Workflow.now/0` from the task that actually
    # produced a given command, rather than pinning every call to the newest task.
    %{
      index
      | latest_task_started: {event, attrs},
        task_times: index.task_times ++ [{index.command_count, event.event_time}]
    }
  end

  defp index_event(
         %{event_id: event_id, attributes: {:activity_task_scheduled_event_attributes, attrs}},
         index,
         _codec
       ) do
    activity = %{state: :scheduled, scheduled_event_id: event_id, scheduled: attrs}
    signature = CommandSignature.activity(attrs)

    index
    |> put_in([Access.key(:activities), attrs.activity_id], activity)
    |> put_in([Access.key(:activity_event_ids), event_id], attrs.activity_id)
    |> command(signature)
  end

  defp index_event(%{attributes: {:activity_task_started_event_attributes, attrs}}, index, _codec) do
    update_activity(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :started, started: attrs})
    )
  end

  defp index_event(
         %{attributes: {:activity_task_completed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_activity(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :completed, completed: attrs})
    )
  end

  defp index_event(%{attributes: {:activity_task_failed_event_attributes, attrs}}, index, _codec) do
    update_activity(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :failed, failed: attrs})
    )
  end

  defp index_event(
         %{attributes: {:activity_task_timed_out_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_activity(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :timed_out, timed_out: attrs})
    )
  end

  defp index_event(
         %{attributes: {:activity_task_canceled_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_activity(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :cancelled, cancelled: attrs})
    )
  end

  defp index_event(
         %{attributes: {:activity_task_cancel_requested_event_attributes, attrs}},
         index,
         _codec
       ) do
    id =
      Map.get(
        index.activity_event_ids,
        attrs.scheduled_event_id,
        Integer.to_string(attrs.scheduled_event_id)
      )

    command(index, {:cancel_activity, id})
  end

  defp index_event(
         %{event_id: event_id, attributes: {:timer_started_event_attributes, attrs}},
         index,
         _codec
       ) do
    timer = %{state: :started, started_event_id: event_id, started: attrs}
    signature = CommandSignature.timer(attrs)

    index
    |> put_in([Access.key(:timers), attrs.timer_id], timer)
    |> command(signature)
  end

  defp index_event(%{attributes: {:timer_fired_event_attributes, attrs}}, index, _codec) do
    update_in(index.timers[attrs.timer_id], fn timer ->
      Map.merge(timer || %{}, %{state: :fired, fired: attrs})
    end)
  end

  defp index_event(%{attributes: {:timer_canceled_event_attributes, attrs}}, index, _codec) do
    index
    |> update_in([Access.key(:timers), attrs.timer_id], fn timer ->
      Map.merge(timer || %{}, %{state: :cancelled, cancelled: attrs})
    end)
    |> command({:cancel_timer, attrs.timer_id})
  end

  defp index_event(%{attributes: {:marker_recorded_event_attributes, attrs}}, index, codec) do
    id = marker_id(attrs, codec)
    signature = {:marker, attrs.marker_name, id}

    marker = %{
      attributes: attrs,
      id: id,
      data: marker_data(attrs, codec),
      failure: marker_failure_details(attrs, codec)
    }

    index
    |> put_in([Access.key(:markers), signature], marker)
    |> command(signature)
  end

  defp index_event(
         %{attributes: {:workflow_execution_signaled_event_attributes, attrs}} = event,
         index,
         codec
       ) do
    signal = %{
      event_id: event.event_id,
      name: attrs.signal_name,
      args: Codec.decode(codec, attrs.input),
      headers: Temporal.Common.Payloads.codec_decode_header(attrs.header, codec),
      after_command_count: index.command_count
    }

    index
    |> Map.put(:signals, index.signals ++ [signal])
    |> put_external_delivery(event.event_id, :signal, event.event_id, index.command_count)
  end

  defp index_event(
         %{attributes: {:workflow_execution_cancel_requested_event_attributes, attrs}},
         index,
         _codec
       ) do
    %{
      index
      | cancellation: attrs,
        cancellation_after_command_count: index.command_count
    }
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:start_child_workflow_execution_initiated_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    child = %{state: :initiated, initiated_event_id: event_id, initiated: attrs}
    signature = CommandSignature.child(attrs)

    index
    |> put_in([Access.key(:children), attrs.workflow_id], child)
    |> put_in([Access.key(:child_event_ids), event_id], attrs.workflow_id)
    |> command(signature)
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_started_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :started, started: attrs})
    )
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_completed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :completed, completed: attrs})
    )
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_failed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :failed, failed: attrs})
    )
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_canceled_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :cancelled, cancelled: attrs})
    )
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_timed_out_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :timed_out, timed_out: attrs})
    )
  end

  defp index_event(
         %{attributes: {:child_workflow_execution_terminated_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :terminated, terminated: attrs})
    )
  end

  defp index_event(
         %{attributes: {:start_child_workflow_execution_failed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_child(
      index,
      attrs.initiated_event_id,
      &Map.merge(&1, %{state: :start_failed, start_failed: attrs})
    )
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:signal_external_workflow_execution_initiated_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    id = empty_default(attrs.control, "external-signal-#{map_size(index.external) + 1}")

    signature = CommandSignature.external_signal(id, attrs)

    index
    |> put_in([Access.key(:external), signature], %{
      state: :initiated,
      initiated_event_id: event_id
    })
    |> put_in([Access.key(:external_event_ids), event_id], signature)
    |> command(signature)
  end

  defp index_event(
         %{attributes: {:external_workflow_execution_signaled_event_attributes, attrs}},
         index,
         _codec
       ) do
    complete_external(index, attrs.initiated_event_id)
  end

  defp index_event(
         %{attributes: {:signal_external_workflow_execution_failed_event_attributes, attrs}},
         index,
         _codec
       ) do
    fail_external(index, attrs.initiated_event_id, attrs)
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes:
             {:request_cancel_external_workflow_execution_initiated_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    id = empty_default(attrs.control, "external-cancel-#{map_size(index.external) + 1}")

    signature = CommandSignature.external_cancel(id, attrs)

    index
    |> put_in([Access.key(:external), signature], %{
      state: :initiated,
      initiated_event_id: event_id
    })
    |> put_in([Access.key(:external_event_ids), event_id], signature)
    |> command(signature)
  end

  defp index_event(
         %{attributes: {:external_workflow_execution_cancel_requested_event_attributes, attrs}},
         index,
         _codec
       ) do
    complete_external(index, attrs.initiated_event_id)
  end

  defp index_event(
         %{
           attributes:
             {:request_cancel_external_workflow_execution_failed_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    fail_external(index, attrs.initiated_event_id, attrs)
  end

  defp index_event(
         %{attributes: {:upsert_workflow_search_attributes_event_attributes, attrs}},
         index,
         _codec
       ),
       do: command(index, CommandSignature.search_attributes(attrs))

  defp index_event(
         %{attributes: {:workflow_properties_modified_event_attributes, attrs}},
         index,
         _codec
       ),
       do: command(index, CommandSignature.memo(attrs))

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:workflow_execution_update_admitted_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    update_id = attrs.request.meta.update_id

    update = %{
      status: :new,
      protocol_instance_id: update_id,
      request_message_id: "#{update_id}/request",
      sequencing_event_id: event_id,
      admitted_event_id: event_id,
      admitted: attrs,
      after_command_count: index.command_count,
      request: attrs.request
    }

    put_update(index, update_id, update, event_id)
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:workflow_execution_update_accepted_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    update_id = attrs.protocol_instance_id

    update = %{
      status: :accepted,
      protocol_instance_id: update_id,
      request_message_id: attrs.accepted_request_message_id,
      sequencing_event_id: attrs.accepted_request_sequencing_event_id,
      accepted_event_id: event_id,
      accepted: attrs,
      after_command_count: index.command_count,
      request: attrs.accepted_request
    }

    signature = CommandSignature.update_acceptance(update_id)

    index
    |> put_update(update_id, update, event_id)
    |> command(signature)
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:workflow_execution_update_completed_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    update_id = attrs.meta.update_id

    update = %{
      status: :completed,
      protocol_instance_id: update_id,
      completed_event_id: event_id,
      completed: attrs,
      after_command_count: index.command_count,
      outcome: attrs.outcome
    }

    signature = CommandSignature.update_completion(attrs.meta.update_id)

    index
    |> put_update(update_id, update, event_id)
    |> command(signature)
  end

  defp index_event(
         %{
           event_id: event_id,
           attributes: {:workflow_execution_update_rejected_event_attributes, attrs}
         },
         index,
         _codec
       ) do
    update_id = attrs.protocol_instance_id

    update = %{
      status: :rejected,
      protocol_instance_id: update_id,
      request_message_id: attrs.rejected_request_message_id,
      sequencing_event_id: attrs.rejected_request_sequencing_event_id,
      rejected_event_id: event_id,
      rejected: attrs,
      after_command_count: index.command_count,
      request: attrs.rejected_request,
      failure: attrs.failure
    }

    signature = CommandSignature.update_rejection(update_id)

    # The generated Rejected event mirrors the Rejection protocol body one-for-one, so it
    # represents one persisted protocol-message command just like Accepted and Completed.
    index
    |> put_update(update_id, update, event_id)
    |> command(signature)
  end

  defp index_event(
         %{event_id: event_id, attributes: {:nexus_operation_scheduled_event_attributes, attrs}},
         index,
         _codec
       ) do
    id = "nexus-#{map_size(index.nexus) + 1}"
    signature = CommandSignature.nexus(id, attrs)
    nexus = %{state: :scheduled, scheduled_event_id: event_id, scheduled: attrs}

    index
    |> put_in([Access.key(:nexus), signature], nexus)
    |> put_in([Access.key(:nexus_event_ids), event_id], signature)
    |> command(signature)
  end

  defp index_event(
         %{attributes: {:nexus_operation_cancel_requested_event_attributes, attrs}},
         index,
         _codec
       ) do
    signature = Map.fetch!(index.nexus_event_ids, attrs.scheduled_event_id)
    command(index, {:cancel_nexus, signature})
  end

  defp index_event(
         %{attributes: {:nexus_operation_started_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_nexus(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :started, started: attrs})
    )
  end

  defp index_event(
         %{attributes: {:nexus_operation_completed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_nexus(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :completed, completed: attrs})
    )
  end

  defp index_event(
         %{attributes: {:nexus_operation_failed_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_nexus(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :failed, failed: attrs})
    )
  end

  defp index_event(
         %{attributes: {:nexus_operation_canceled_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_nexus(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :cancelled, cancelled: attrs})
    )
  end

  defp index_event(
         %{attributes: {:nexus_operation_timed_out_event_attributes, attrs}},
         index,
         _codec
       ) do
    update_nexus(
      index,
      attrs.scheduled_event_id,
      &Map.merge(&1, %{state: :timed_out, timed_out: attrs})
    )
  end

  defp index_event(_event, index, _codec), do: index

  defp command(index, signature) do
    %{
      index
      | command_signatures: [signature | index.command_signatures],
        command_count: index.command_count + 1
    }
  end

  defp put_update(index, update_id, update, event_id) do
    first_seen? = not Map.has_key?(index.updates, update_id)
    order = if first_seen?, do: index.update_order ++ [update_id], else: index.update_order

    updated = %{
      index
      | updates:
          Map.put(
            index.updates,
            update_id,
            Map.merge(Map.get(index.updates, update_id, %{}), update)
          ),
        update_order: order
    }

    if first_seen? do
      put_external_delivery(
        updated,
        event_id,
        :update,
        update_id,
        Map.get(update, :after_command_count, index.command_count)
      )
    else
      updated
    end
  end

  defp put_external_delivery(index, event_id, kind, id, after_command_count) do
    entry = %{
      event_id: event_id,
      kind: kind,
      id: id,
      after_command_count: after_command_count
    }

    %{index | external_delivery_order: index.external_delivery_order ++ [entry]}
  end

  defp record_event_command_count(index, %{event_id: event_id})
       when is_integer(event_id) and event_id > 0 do
    %{
      index
      | event_command_counts: Map.put(index.event_command_counts, event_id, index.command_count)
    }
  end

  defp record_event_command_count(index, _event), do: index

  defp update_activity(index, event_id, fun) do
    case Map.fetch(index.activity_event_ids, event_id) do
      {:ok, id} -> update_in(index.activities[id], fun)
      :error -> index
    end
  end

  defp update_child(index, event_id, fun) do
    case Map.fetch(index.child_event_ids, event_id) do
      {:ok, id} -> update_in(index.children[id], fun)
      :error -> index
    end
  end

  defp update_nexus(index, event_id, fun) do
    case Map.fetch(index.nexus_event_ids, event_id) do
      {:ok, id} -> update_in(index.nexus[id], fun)
      :error -> index
    end
  end

  defp complete_external(index, event_id) do
    case Map.fetch(index.external_event_ids, event_id) do
      {:ok, signature} -> update_in(index.external[signature], &Map.put(&1, :state, :completed))
      :error -> index
    end
  end

  defp fail_external(index, event_id, failure) do
    case Map.fetch(index.external_event_ids, event_id) do
      {:ok, signature} ->
        update_in(index.external[signature], &Map.merge(&1, %{state: :failed, failure: failure}))

      :error ->
        index
    end
  end

  defp empty_default("", default), do: default
  defp empty_default(nil, default), do: default
  defp empty_default(value, _default), do: value

  defp marker_id(attrs, codec) do
    case attrs.details do
      %{"id" => payloads} -> codec |> Codec.decode(payloads) |> List.first()
      _ -> Integer.to_string(attrs.workflow_task_completed_event_id)
    end
  rescue
    _ -> Integer.to_string(attrs.workflow_task_completed_event_id)
  end

  @doc "The `Failure` a marker recorded, or `nil` when it recorded a successful outcome."
  def marker_failure(%{failure: failure}), do: failure
  def marker_failure(_marker), do: nil

  defp marker_failure_details(attrs, codec) do
    case attrs.details do
      %{"failure" => payloads} ->
        codec
        |> Codec.decode(payloads)
        |> List.first()
        |> Protobuf.decode(Temporal.Api.Failure.V1.Failure)

      _ ->
        nil
    end
  rescue
    _ -> nil
  end

  defp marker_data(attrs, codec) do
    case attrs.details do
      %{"data" => payloads} -> codec |> Codec.decode(payloads) |> unwrap()
      %{"result" => payloads} -> codec |> Codec.decode(payloads) |> unwrap()
      _ -> nil
    end
  rescue
    _ -> nil
  end

  defp unwrap([one]), do: one
  defp unwrap(values), do: values
end
