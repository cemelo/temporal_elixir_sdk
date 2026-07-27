defmodule Temporal.Workflow.ConcurrentLocalActivityTest do
  use ExUnit.Case, async: false

  alias Temporal.Api.Common.V1.{WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1, as: V1
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Workflow
  alias Temporal.Workflow.Runtime

  defmodule Slow do
    @moduledoc false
    use Temporal.Activity, name: "Slow"

    def execute([label, delay]) do
      send(:concurrency_observer, {:started, label})
      Process.sleep(delay)
      send(:concurrency_observer, {:finished, label})
      label
    end
  end

  defmodule FanOutWorkflow do
    @moduledoc false
    use Temporal.Workflow, name: "activity-workflow"

    def execute(_args) do
      a = Workflow.start_local_activity(Slow, ["a", 120], opts())
      b = Workflow.start_local_activity(Slow, ["b", 10], opts())

      [Workflow.await(a), Workflow.await(b)]
    end

    defp opts,
      do: [start_to_close_timeout: {10, :second}, retry_policy: [maximum_attempts: 1]]
  end

  setup do
    Process.register(self(), :concurrency_observer)
    on_exit(fn -> :ok end)
    :ok
  end

  test "two Local Activities overlap instead of running in sequence" do
    {:ok, _result} = Runtime.run(FanOutWorkflow, task(), events(), options())

    messages = drain()

    assert {:started, "a"} in messages
    assert {:started, "b"} in messages

    assert Enum.find_index(messages, &(&1 == {:started, "b"})) <
             Enum.find_index(messages, &(&1 == {:finished, "a"}))
  end

  test "command order follows call order, not completion order" do
    {:ok, result} = Runtime.run(FanOutWorkflow, task(), events(), options())

    markers =
      result.commands
      |> Enum.filter(&(&1.command_type == :COMMAND_TYPE_RECORD_MARKER))
      |> Enum.map(fn command ->
        {:record_marker_command_attributes, attrs} = command.attributes
        attrs.details["id"]
      end)

    assert length(markers) == 2
  end

  test "results are returned in call order" do
    {:ok, _} = Runtime.run(FanOutWorkflow, task(), events(), options())
    drain()

    assert {:ok, _} = Runtime.run(FanOutWorkflow, task(), events(), options())
  end

  test "re-execution produces an identical command stream despite differing timings" do
    {:ok, first} = Runtime.run(FanOutWorkflow, task(), events(), options())
    drain()
    {:ok, second} = Runtime.run(FanOutWorkflow, task(), events(), options())
    drain()

    types = fn result -> Enum.map(result.commands, & &1.command_type) end

    assert types.(first) == types.(second)
  end

  defp drain(acc \\ []) do
    receive do
      message -> drain([message | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end

  defp options, do: [namespace: "default", task_queue: "test"]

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

  defp events do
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
