defmodule Temporal.Workflow.Context do
  @moduledoc "Immutable metadata for the current Workflow Execution and task."

  @enforce_keys [:namespace, :task_queue, :workflow_id, :run_id, :workflow_type]
  defstruct [
    :namespace,
    :task_queue,
    :workflow_id,
    :run_id,
    :workflow_type,
    :attempt,
    :history_length,
    :history_size,
    :continued_run_id,
    :first_execution_run_id,
    :original_execution_run_id,
    :parent,
    :memo,
    :search_attributes,
    :retry_policy,
    :cron_schedule,
    :last_completion_result,
    :continued_failure,
    :start_time,
    :task_started_time,
    :suggest_continue_as_new,
    :workflow_execution_timeout,
    :workflow_run_timeout,
    :workflow_task_timeout,
    :priority,
    :root_execution,
    :parent_execution,
    :worker_deployment_version,
    headers: %{},
    # Prefer `Temporal.Workflow.replaying?/0`, which also considers command position.
    replaying?: false
  ]

  @type t :: %__MODULE__{}
end
