defmodule Temporal.Workflow.OutboundStageTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1, as: V1
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow
  alias Temporal.Workflow.Runtime

  defmodule Recorder do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:stage, operation})
      next.(input)
    end
  end

  defmodule LegacyInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:legacy, operation})
      next.(input)
    end
  end

  defmodule TimerWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      Workflow.start_timer({5, :second})
      :done
    end
  end

  defmodule NexusWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      Workflow.start_nexus("endpoint", "service", "operation", %{})
      :done
    end
  end

  defmodule LocalActivityWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      Workflow.start_local_activity(Echo, [1],
        start_to_close_timeout: {5, :second},
        retry_policy: [maximum_attempts: 1]
      )

      :done
    end
  end

  defmodule Echo do
    @moduledoc false
    use Temporal.Activity, name: "Echo"

    def execute([value]), do: value
  end

  defp run(workflow) do
    Runtime.run(workflow, task(), base_events(), options())
  end

  test "start_timer routes through its outbound stage" do
    run(TimerWorkflow)
    assert_received {:stage, :start_timer}
  end

  test "start_nexus routes through its outbound stage" do
    run(NexusWorkflow)
    assert_received {:stage, :start_nexus_operation}
  end

  test "start_local_activity routes through its outbound stage" do
    run(LocalActivityWorkflow)
    assert_received {:stage, :start_local_activity}
  end

  test "an interceptor declaring no operations still only sees :client_rpc stages" do
    run(TimerWorkflow)

    refute_received {:legacy, :start_timer}
  end

  defp options do
    [
      namespace: "default",
      task_queue: "test",
      interceptors: [{Recorder, self()}, {LegacyInterceptor, self()}]
    ]
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "activity-workflow"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp base_events do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "activity-workflow"},
          task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "test"},
          input: DataConverter.encode(Temporal.Common.DataConverter.ErlangTerm, []),
          attempt: 1,
          first_execution_run_id: "run-id",
          original_execution_run_id: "run-id"
        }
      ),
      event(
        2,
        :EVENT_TYPE_WORKFLOW_TASK_SCHEDULED,
        :workflow_task_scheduled_event_attributes,
        %V1.WorkflowTaskScheduledEventAttributes{}
      ),
      event(
        3,
        :EVENT_TYPE_WORKFLOW_TASK_STARTED,
        :workflow_task_started_event_attributes,
        %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
      )
    ]
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end
end
