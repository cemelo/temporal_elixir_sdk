defmodule Temporal.Workflow.ContextFieldsTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1, as: V1
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow
  alias Temporal.Workflow.Runtime

  defmodule Capture do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args), do: send(self(), {:context, Workflow.info()})
  end

  defp base_attrs(extra) do
    struct(
      %V1.WorkflowExecutionStartedEventAttributes{
        workflow_type: %WorkflowType{name: "activity-workflow"},
        task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "tq"},
        input: DataConverter.encode(Temporal.Common.DataConverter.ErlangTerm, []),
        attempt: 1,
        first_execution_run_id: "run-id",
        original_execution_run_id: "run-id"
      },
      extra
    )
  end

  test "the timeouts are populated from the started event" do
    attrs =
      base_attrs(
        workflow_execution_timeout: %Google.Protobuf.Duration{seconds: 3600},
        workflow_run_timeout: %Google.Protobuf.Duration{seconds: 600},
        workflow_task_timeout: %Google.Protobuf.Duration{seconds: 10}
      )

    context = context_for(attrs)
    assert context.workflow_execution_timeout == 3_600_000
    assert context.workflow_run_timeout == 600_000
    assert context.workflow_task_timeout == 10_000
  end

  test "absent timeouts stay nil rather than becoming zero" do
    context = context_for(base_attrs([]))

    assert context.workflow_execution_timeout == nil
    assert context.workflow_run_timeout == nil
    assert context.workflow_task_timeout == nil
  end

  test "parent execution is populated" do
    parent = %WorkflowExecution{workflow_id: "parent-wf", run_id: "parent-run"}
    context = context_for(base_attrs(parent_workflow_execution: parent))

    assert context.parent_execution.workflow_id == "parent-wf"
  end

  defp context_for(attrs) do
    events = [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        attrs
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

    {:ok, _} = Runtime.run(Capture, task(), events, namespace: "ns", task_queue: "tq")
    receive do: ({:context, context} -> context)
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "activity-workflow"},
      workflow_execution_task_queue: %Temporal.Api.Taskqueue.V1.TaskQueue{name: "tq"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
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
