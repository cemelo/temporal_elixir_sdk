defmodule Temporal.Worker.Executor.LocalActivity do
  @moduledoc false

  # Worker-side hooks for local Activity execution: concurrency slots and the Activity context
  # bridge. The Workflow Runtime owns marker recording, replay, retry, and timeouts; this module
  # only supplies what requires Worker state.

  alias Temporal.Activity.Context, as: ActivityContext
  alias Temporal.Activity.Executor, as: ActivityExecutor
  alias Temporal.Worker.SlotSupplier
  alias Temporal.Workflow.LocalActivity.Context, as: LocalContext

  def hooks(connection, options) do
    slots = Keyword.get(options, :local_activity_slots)

    interceptors =
      if(connection, do: connection.interceptors, else: []) ++
        Keyword.get(options, :interceptors, [])

    slot_info = %{
      type: :local_activity,
      task_queue: Keyword.get(options, :task_queue),
      sticky?: false
    }

    %{
      acquire: fn -> acquire(slots, slot_info) end,
      release: fn -> release(slots) end,
      setup: &attach_activity_context(&1, connection, interceptors),
      invoke: &invoke/3
    }
  end

  defp invoke(module, args, local_context) do
    ActivityExecutor.invoke(module, args, ActivityContext.current!(), info: local_context)
  end

  defp acquire(nil, _slot_info), do: :ok

  defp acquire(slots, slot_info) do
    result = SlotSupplier.acquire(slots, slot_info)
    SlotSupplier.occupy(slots, monitor?: true)
    result
  end

  defp release(nil), do: :ok
  defp release(slots), do: SlotSupplier.release(slots, :completed, occupied?: true)

  # Activity modules written against the server Activity API keep working when run as local
  # Activities: they get an Activity context alongside the local one, with heartbeats redirected to
  # the local context so nothing reaches the server. There is no Activity Task, so `task` is nil and
  # asynchronous completion is unavailable — both documented in
  # `Temporal.Workflow.LocalActivity.Context`.
  defp attach_activity_context(%LocalContext{} = context, connection, interceptors) do
    ActivityContext.attach(%ActivityContext{
      connection: connection,
      task: nil,
      namespace: context.namespace,
      task_queue: context.task_queue,
      identity: connection && connection.identity,
      activity_type: context.activity_type,
      activity_id: context.activity_id,
      workflow_type: context.workflow_type,
      workflow_id: context.workflow_id,
      run_id: context.run_id,
      attempt: context.attempt,
      scheduled_time: context.scheduled_time,
      started_time: context.scheduled_time,
      deadline: context.deadline,
      heartbeat_details: context.heartbeat_details,
      heartbeat_handler: fn details ->
        LocalContext.heartbeat(details)
        :ok
      end,
      is_local?: true,
      interceptors: interceptors
    })

    fn -> ActivityContext.detach() end
  end
end
