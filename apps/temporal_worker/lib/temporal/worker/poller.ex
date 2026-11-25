defmodule Temporal.Worker.Poller do
  @moduledoc false
  use GenServer
  require Logger

  alias Temporal.Worker.DeploymentOptions
  alias Temporal.Client.Service
  alias Temporal.Common.Metrics, as: CommonMetrics
  alias Temporal.Common.Telemetry
  alias Temporal.Worker.{Metrics, PollerScaler, RateLimiter, SlotSupplier}
  alias Temporal.Api.Taskqueue.V1.{PollerPoolInfo, TaskQueue, TaskQueueMetadata}
  alias Temporal.Api.Workflowservice.V1, as: WS

  def start_link(options), do: GenServer.start_link(__MODULE__, options)

  @impl true
  def init(options) do
    state = %{
      type: Keyword.fetch!(options, :type),
      id: Keyword.fetch!(options, :id),
      poller_id: Keyword.fetch!(options, :poller_id),
      connection: Keyword.fetch!(options, :connection),
      namespace: Keyword.get(options, :namespace, Keyword.fetch!(options, :connection).namespace),
      task_queue: Keyword.fetch!(options, :task_queue),
      identity: Keyword.fetch!(options, :connection).identity,
      options: options,
      sticky_poller?: Keyword.get(options, :sticky_poller?, false),
      backoff: 100
    }

    Metrics.poller_start(metric_tags(state))
    send(self(), :poll)
    {:ok, state}
  end

  @impl true
  def handle_info(:poll, state) do
    slot = Temporal.Worker.Supervisor.via(state.id, :"#{state.type}_slots")
    rate = Temporal.Worker.Supervisor.via(state.id, :"#{state.type}_rate")

    :ok =
      SlotSupplier.acquire(slot, %{
        type: state.type,
        task_queue: state.task_queue,
        sticky?: state.sticky_poller?
      })

    :ok = RateLimiter.wait(rate)

    result = Telemetry.span([:worker, :poll], metadata(state), fn -> poll(state) end)

    case result do
      {:ok, %{task_token: token} = empty} when token in [<<>>, ""] ->
        report_scaling(state, empty)
        Metrics.poll_outcome(metric_tags(state), :empty)
        SlotSupplier.release(slot, :completed)
        send(self(), :poll)
        {:noreply, %{state | backoff: 100}}

      {:ok, task} ->
        report_scaling(state, task)
        Metrics.poll_outcome(metric_tags(state), :task)
        report_schedule_to_start(state, task)
        start_execution(state, task, slot)
        send(self(), :poll)
        {:noreply, %{state | backoff: 100}}

      {:error, error} ->
        Metrics.poll_outcome(metric_tags(state), :error, CommonMetrics.failure_reason(error))
        SlotSupplier.release(slot, :failed)
        Logger.warning("Temporal #{state.type} poll failed: #{inspect(error)}")
        backoff = min(state.backoff * 2, 10_000)
        Process.send_after(self(), :poll, state.backoff)
        {:noreply, %{state | backoff: backoff}}
    end
  end

  defp report_scaling(%{sticky_poller?: true}, _task), do: :ok

  defp report_scaling(state, task) do
    PollerScaler.report(
      Keyword.get(state.options, :poller_scaler),
      state.type,
      Map.get(task, :poller_scaling_decision)
    )
  end

  defp poll(%{type: :workflow} = state) do
    task_queue =
      if state.sticky_poller? do
        %TaskQueue{
          name: Keyword.fetch!(state.options, :sticky_task_queue),
          kind: :TASK_QUEUE_KIND_STICKY,
          normal_name: state.task_queue
        }
      else
        %TaskQueue{name: state.task_queue, kind: :TASK_QUEUE_KIND_NORMAL}
      end

    request = %WS.PollWorkflowTaskQueueRequest{
      namespace: state.namespace,
      task_queue: task_queue,
      identity: state.identity,
      worker_instance_key: state.id,
      worker_control_task_queue:
        Temporal.Worker.Commands.control_queue_for(state.id, state.namespace),
      poller_pool_info: poller_pool_info(state),
      deployment_options:
        DeploymentOptions.to_proto(Keyword.get(state.options, :deployment_options))
    }

    Service.rpc(state.connection, :workflow, :poll_workflow_task_queue, request,
      timeout: state.connection.long_poll_timeout
    )
  end

  defp poll(%{type: :activity} = state) do
    request = %WS.PollActivityTaskQueueRequest{
      namespace: state.namespace,
      task_queue: %TaskQueue{name: state.task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      identity: state.identity,
      worker_instance_key: state.id,
      worker_control_task_queue:
        Temporal.Worker.Commands.control_queue_for(state.id, state.namespace),
      task_queue_metadata: task_queue_metadata(state),
      poller_pool_info: poller_pool_info(state),
      deployment_options:
        DeploymentOptions.to_proto(Keyword.get(state.options, :deployment_options))
    }

    Service.rpc(state.connection, :workflow, :poll_activity_task_queue, request,
      timeout: state.connection.long_poll_timeout
    )
  end

  defp poll(%{type: :nexus} = state) do
    request = %WS.PollNexusTaskQueueRequest{
      namespace: state.namespace,
      task_queue: %TaskQueue{name: state.task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      identity: state.identity,
      worker_instance_key: state.id,
      poller_pool_info: poller_pool_info(state),
      deployment_options:
        DeploymentOptions.to_proto(Keyword.get(state.options, :deployment_options))
    }

    Service.rpc(state.connection, :workflow, :poll_nexus_task_queue, request,
      timeout: state.connection.long_poll_timeout
    )
  end

  # How many pollers this Worker is aiming to run for this queue and task type, which the server
  # uses to judge its scaling hints. An autoscaling pool reports its live count; a fixed pool
  # reports the configured one.
  defp poller_pool_info(state) do
    %PollerPoolInfo{target_pollers: target_pollers(state)}
  end

  defp target_pollers(%{sticky_poller?: true} = state) do
    Keyword.get(
      state.options,
      :sticky_workflow_pollers,
      Keyword.get(state.options, :workflow_pollers, 0)
    )
  end

  defp target_pollers(state) do
    configured = Keyword.get(state.options, :"#{state.type}_pollers", 0)

    case Keyword.get(state.options, :poller_scaler) do
      nil ->
        configured

      scaler ->
        try do
          scaler |> PollerScaler.targets() |> Map.get(state.type, configured)
        catch
          :exit, _unavailable -> configured
        end
    end
  end

  defp task_queue_metadata(state) do
    case Keyword.get(state.options, :max_task_queue_activities_per_second) do
      nil ->
        nil

      rate ->
        %TaskQueueMetadata{max_tasks_per_second: %Google.Protobuf.DoubleValue{value: rate * 1.0}}
    end
  end

  defp report_schedule_to_start(%{type: :workflow} = state, task) do
    emit_schedule_to_start(state, task.scheduled_time, task.started_time, %{
      workflow_type: task.workflow_type && task.workflow_type.name
    })
  end

  defp report_schedule_to_start(%{type: :activity} = state, task) do
    scheduled = task.current_attempt_scheduled_time || task.scheduled_time

    emit_schedule_to_start(state, scheduled, task.started_time, %{
      activity_type: task.activity_type && task.activity_type.name,
      workflow_type: task.workflow_type && task.workflow_type.name
    })
  end

  defp report_schedule_to_start(_state, _task), do: :ok

  defp emit_schedule_to_start(state, scheduled, started, extra) do
    case Metrics.elapsed_native(scheduled, started) do
      nil ->
        :ok

      duration ->
        Metrics.schedule_to_start(Map.merge(metric_tags(state), extra), duration)
    end
  end

  defp start_execution(state, task, slot) do
    task_supervisor = Temporal.Worker.Supervisor.via(state.id, :tasks)

    case start_task(task_supervisor, state, task, slot) do
      {:ok, _pid} ->
        :ok

      {:error, reason} ->
        SlotSupplier.release(slot, :failed)

        Logger.error(
          "Temporal #{state.type} task could not be started and its slot was returned: " <>
            inspect(reason)
        )

        :ok
    end
  end

  defp start_task(task_supervisor, state, task, slot) do
    Task.Supervisor.start_child(task_supervisor, fn ->
      SlotSupplier.occupy(slot, monitor?: true)

      try do
        executor =
          case state.type do
            :workflow -> Temporal.Worker.Executor.Workflow
            :activity -> Temporal.Worker.Executor.Activity
            :nexus -> Temporal.Worker.Executor.Nexus
          end

        result = executor.execute(task, state.options)
        log_execution_result(result, state)
        SlotSupplier.release(slot, :completed, occupied?: true)
      rescue
        exception ->
          SlotSupplier.release(slot, :failed, occupied?: true)
          Logger.error(Exception.format(:error, exception, __STACKTRACE__))
      catch
        kind, reason ->
          SlotSupplier.release(slot, :failed, occupied?: true)
          :erlang.raise(kind, reason, __STACKTRACE__)
      end
    end)
  catch
    :exit, reason ->
      {:error, reason}
  end

  defp log_execution_result({:error, reason} = result, state) do
    Logger.error(
      "Temporal #{state.type} task execution failed for worker identity " <>
        "#{inspect(state.identity)}: #{inspect(reason)}"
    )

    result
  end

  defp log_execution_result(result, _state), do: result

  defp metric_tags(state) do
    %{
      namespace: state.namespace,
      task_queue: state.task_queue,
      task_type: state.type,
      worker_type: Metrics.worker_type(state.type),
      poller_type: Metrics.poller_type(state.type, state.sticky_poller?)
    }
  end

  defp metadata(state),
    do: %{
      worker_id: state.id,
      task_type: state.type,
      temporal_namespace: state.namespace,
      temporal_task_queue:
        if(state.sticky_poller?,
          do: Keyword.fetch!(state.options, :sticky_task_queue),
          else: state.task_queue
        ),
      sticky: state.sticky_poller?
    }
end
