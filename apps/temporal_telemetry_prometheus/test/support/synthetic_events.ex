defmodule Temporal.Telemetry.Prometheus.SyntheticEvents do
  @moduledoc """
  One synthetic `:telemetry` event per metric in the standard set.

  Kept out of the test file so the reporter test reads as "emit, scrape, compare" and the shape of
  each event stays in one place next to the metric it feeds.
  """

  @namespace "default"
  @task_queue "orders"
  @workflow_type "OrderWorkflow"
  @activity_type "ChargeCard"

  @doc "Native time units for a whole number of milliseconds, so golden values stay exact."
  def ms(milliseconds), do: System.convert_time_unit(milliseconds, :millisecond, :native)

  def emit_all do
    client()
    worker()
    cache()
    workflow_task()
    workflow_outcome()
    activity()
    local_activity()
    nexus()
    :ok
  end

  defp workflow_outcome do
    :telemetry.execute([:temporal, :workflow, :task, :stop], %{duration: ms(40)}, %{
      temporal_namespace: @namespace,
      temporal_task_queue: @task_queue,
      workflow_type: @workflow_type,
      status: :ok,
      outcome: :ok,
      failure_reason: nil,
      replaying?: true
    })

    for outcome <- [:completed, :failed, :cancelled, :continued_as_new] do
      :telemetry.execute([:temporal, :workflow, :outcome], %{count: 1}, %{
        temporal_namespace: @namespace,
        temporal_task_queue: @task_queue,
        workflow_type: @workflow_type,
        outcome: outcome
      })
    end

    :telemetry.execute([:temporal, :workflow, :endtoend], %{duration: ms(9_000)}, %{
      temporal_namespace: @namespace,
      temporal_task_queue: @task_queue,
      workflow_type: @workflow_type
    })
  end

  defp local_activity do
    base = %{
      temporal_namespace: @namespace,
      temporal_task_queue: @task_queue,
      temporal_activity_type: @activity_type,
      temporal_workflow_type: @workflow_type
    }

    :telemetry.execute(
      [:temporal, :local_activity, :execute, :stop],
      %{duration: ms(4)},
      Map.merge(base, %{outcome: :completed, failure_reason: nil})
    )

    :telemetry.execute(
      [:temporal, :local_activity, :execute, :stop],
      %{duration: ms(6)},
      Map.merge(base, %{outcome: :failed, failure_reason: :application_error})
    )

    :telemetry.execute(
      [:temporal, :local_activity, :execute, :stop],
      %{duration: ms(2)},
      Map.merge(base, %{outcome: :cancelled, failure_reason: nil})
    )

    :telemetry.execute([:temporal, :local_activity, :endtoend], %{duration: ms(4)}, base)
  end

  defp nexus do
    base = %{temporal_namespace: @namespace, temporal_task_queue: @task_queue}

    :telemetry.execute(
      [:temporal, :nexus, :task, :stop],
      %{duration: ms(11)},
      Map.merge(base, %{status: :ok, outcome: :ok, failure_reason: nil})
    )

    :telemetry.execute(
      [:temporal, :nexus, :task, :stop],
      %{duration: ms(21)},
      Map.merge(base, %{status: :error, outcome: :failed, failure_reason: :application_error})
    )

    :telemetry.execute(
      [:temporal, :worker, :task, :schedule_to_start],
      %{duration: ms(3)},
      Map.merge(base, %{task_type: :nexus})
    )
  end

  defp client do
    :telemetry.execute([:temporal, :client, :request], %{count: 1, duration: ms(12)}, %{
      namespace: @namespace,
      operation: "StartWorkflowExecution",
      long_poll?: false,
      status: :ok,
      failure_reason: nil
    })

    :telemetry.execute([:temporal, :client, :request], %{count: 1, duration: ms(30)}, %{
      namespace: @namespace,
      operation: "StartWorkflowExecution",
      long_poll?: false,
      status: :error,
      failure_reason: :unavailable
    })

    :telemetry.execute([:temporal, :client, :request], %{count: 1, duration: ms(60_000)}, %{
      namespace: @namespace,
      operation: "PollWorkflowTaskQueue",
      long_poll?: true,
      status: :ok,
      failure_reason: nil
    })

    :telemetry.execute([:temporal, :client, :request], %{count: 1, duration: ms(1_000)}, %{
      namespace: @namespace,
      operation: "PollWorkflowTaskQueue",
      long_poll?: true,
      status: :error,
      failure_reason: :timeout
    })
  end

  defp worker do
    :telemetry.execute([:temporal, :worker, :start], %{count: 1}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :workflow,
      worker_type: "WorkflowWorker"
    })

    :telemetry.execute([:temporal, :worker, :poller, :start], %{count: 1}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :workflow,
      worker_type: "WorkflowWorker",
      poller_type: "workflow_task"
    })

    :telemetry.execute([:temporal, :worker, :pollers], %{count: 2}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :workflow,
      worker_type: "WorkflowWorker",
      poller_type: "workflow_task"
    })

    :telemetry.execute([:temporal, :worker, :slots], %{available: 98, used: 2}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :workflow,
      worker_type: "WorkflowWorker"
    })

    for {task_type, outcome} <- [
          {:workflow, :empty},
          {:workflow, :task},
          {:activity, :empty},
          {:activity, :task},
          {:nexus, :empty}
        ] do
      :telemetry.execute([:temporal, :worker, :poll, :outcome], %{count: 1}, %{
        namespace: @namespace,
        task_queue: @task_queue,
        task_type: task_type,
        worker_type: "WorkflowWorker",
        poller_type: "workflow_task",
        outcome: outcome,
        failure_reason: nil
      })
    end

    :telemetry.execute([:temporal, :worker, :task, :schedule_to_start], %{duration: ms(5)}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :workflow,
      worker_type: "WorkflowWorker",
      poller_type: "workflow_task",
      workflow_type: @workflow_type
    })

    :telemetry.execute([:temporal, :worker, :task, :schedule_to_start], %{duration: ms(25)}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      task_type: :activity,
      worker_type: "ActivityWorker",
      poller_type: "activity_task",
      activity_type: @activity_type,
      workflow_type: @workflow_type
    })
  end

  defp cache do
    for outcome <- [:hit, :miss, :forced_eviction] do
      :telemetry.execute([:temporal, :worker, :cache], %{count: 1}, %{
        namespace: @namespace,
        task_queue: @task_queue,
        outcome: outcome
      })
    end

    :telemetry.execute([:temporal, :worker, :cache, :size], %{size: 7}, %{
      namespace: @namespace,
      task_queue: @task_queue
    })
  end

  defp workflow_task do
    :telemetry.execute([:temporal, :workflow, :task, :stop], %{duration: ms(8)}, %{
      temporal_namespace: @namespace,
      temporal_task_queue: @task_queue,
      workflow_type: @workflow_type,
      status: :ok,
      outcome: :ok,
      failure_reason: nil
    })

    :telemetry.execute([:temporal, :workflow, :task, :stop], %{duration: ms(300)}, %{
      temporal_namespace: @namespace,
      temporal_task_queue: @task_queue,
      workflow_type: @workflow_type,
      status: :error,
      outcome: :failed,
      failure_reason: :non_determinism_error
    })
  end

  defp activity do
    for {outcome, failure_reason, duration} <- [
          {:ok, nil, 40},
          {:failed, :application_error, 90},
          {:cancelled, nil, 15}
        ] do
      :telemetry.execute([:temporal, :activity, :execute, :stop], %{duration: ms(duration)}, %{
        temporal_namespace: @namespace,
        temporal_task_queue: @task_queue,
        activity_type: @activity_type,
        workflow_type: @workflow_type,
        status: :ok,
        outcome: outcome,
        failure_reason: failure_reason
      })
    end

    :telemetry.execute([:temporal, :activity, :endtoend], %{duration: ms(2_000)}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      activity_type: @activity_type,
      workflow_type: @workflow_type
    })

    :telemetry.execute([:temporal, :activity, :task_error], %{count: 1}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      activity_type: @activity_type,
      failure_reason: :unavailable
    })

    :telemetry.execute([:temporal, :activity, :unregistered], %{count: 1}, %{
      namespace: @namespace,
      task_queue: @task_queue,
      activity_type: "Unknown"
    })
  end
end
