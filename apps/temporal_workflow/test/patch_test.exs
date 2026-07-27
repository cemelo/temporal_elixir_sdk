defmodule Temporal.Workflow.PatchTest do
  @moduledoc """
  `patched?/1` and `deprecate_patch/1` against `sdk-core`'s patch truth table.

  The row that matters most is "replaying, no marker" → `false`. That is the whole point of the
  API: an execution whose history predates a patch has to keep taking the pre-patch branch, or its
  recorded commands stop lining up and the Workflow Task fails permanently.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.{ActivityType, WorkflowExecution, WorkflowType}
  alias Temporal.Api.History.V1
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1.PollWorkflowTaskQueueResponse
  alias Temporal.Common.DataConverter
  alias Temporal.Failure.DeterminismError
  alias Temporal.Workflow.Runtime

  defmodule UnpatchedWorkflow do
    use Temporal.Workflow, name: "patch-workflow"

    def execute(_args) do
      Temporal.Workflow.start_activity("old", [], id: "activity-1", task_queue: "test")
      :done
    end
  end

  defmodule PatchedWorkflow do
    use Temporal.Workflow, name: "patch-workflow"

    def execute(_args) do
      activity = if Temporal.Workflow.patched?("v2"), do: "new", else: "old"
      Temporal.Workflow.start_activity(activity, [], id: "activity-1", task_queue: "test")
      :done
    end
  end

  defmodule DeprecatingWorkflow do
    use Temporal.Workflow, name: "patch-workflow"

    def execute(_args) do
      Temporal.Workflow.deprecate_patch("v2")
      Temporal.Workflow.start_activity("new", [], id: "activity-1", task_queue: "test")
      :done
    end
  end

  defmodule PostPatchWorkflow do
    use Temporal.Workflow, name: "patch-workflow"

    def execute(_args) do
      Temporal.Workflow.start_activity("new", [], id: "activity-1", task_queue: "test")
      :done
    end
  end

  describe "patched?/1" do
    test "records a marker and returns true on a Workflow Task that is not replaying" do
      assert {:ok, result} =
               Runtime.run(PatchedWorkflow, task(), base_events(), runtime_options())

      assert [marker, schedule, _complete] = result.commands
      assert marker.command_type == :COMMAND_TYPE_RECORD_MARKER
      {:record_marker_command_attributes, attrs} = marker.attributes
      assert attrs.marker_name == "Version"
      assert decode(attrs.details["id"]) == ["patch:v2"]
      assert [%{"patch_id" => "v2", "deprecated" => false}] = decode(attrs.details["data"])

      {:schedule_activity_task_command_attributes, schedule_attrs} = schedule.attributes
      assert schedule_attrs.activity_type.name == "new"
    end

    test "returns false when replaying a history written before the patch existed" do
      history = base_events() ++ [activity_event("old", 4), workflow_task_started(5)]

      assert {:ok, result} =
               Runtime.run(PatchedWorkflow, replay_task(5), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "returns true when replaying a history that recorded the patch" do
      history =
        base_events() ++
          [patch_marker_event(4, false), activity_event("new", 5), workflow_task_started(6)]

      assert {:ok, result} =
               Runtime.run(PatchedWorkflow, replay_task(6), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "returns true when the recorded marker is already deprecated" do
      history =
        base_events() ++
          [patch_marker_event(4, true), activity_event("new", 5), workflow_task_started(6)]

      assert {:ok, result} =
               Runtime.run(PatchedWorkflow, replay_task(6), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "unpatched code replaying an unpatched history is unaffected" do
      history = base_events() ++ [activity_event("old", 4), workflow_task_started(5)]

      assert {:ok, result} =
               Runtime.run(UnpatchedWorkflow, replay_task(5), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "a non-deprecated marker with no patch call left in the code is nondeterministic" do
      history =
        base_events() ++
          [patch_marker_event(4, false), activity_event("new", 5), workflow_task_started(6)]

      assert {:error, {:error, %DeterminismError{}}, _stacktrace} =
               Runtime.run(PostPatchWorkflow, replay_task(6), history, runtime_options())
    end
  end

  describe "deprecate_patch/1" do
    test "records a deprecated marker on a Workflow Task that is not replaying" do
      assert {:ok, result} =
               Runtime.run(DeprecatingWorkflow, task(), base_events(), runtime_options())

      assert [marker, _schedule, _complete] = result.commands
      {:record_marker_command_attributes, attrs} = marker.attributes
      assert attrs.marker_name == "Version"
      assert [%{"patch_id" => "v2", "deprecated" => true}] = decode(attrs.details["data"])
    end

    test "is allowed when replaying a history with no marker" do
      history = base_events() ++ [activity_event("new", 4), workflow_task_started(5)]

      assert {:ok, result} =
               Runtime.run(DeprecatingWorkflow, replay_task(5), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "is allowed when replaying a history that recorded the patch" do
      for deprecated? <- [false, true] do
        history =
          base_events() ++
            [
              patch_marker_event(4, deprecated?),
              activity_event("new", 5),
              workflow_task_started(6)
            ]

        assert {:ok, result} =
                 Runtime.run(DeprecatingWorkflow, replay_task(6), history, runtime_options())

        assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
      end
    end
  end

  describe "retiring a patch entirely" do
    test "a deprecated marker is ignored once the call is removed" do
      history =
        base_events() ++
          [patch_marker_event(4, true), activity_event("new", 5), workflow_task_started(6)]

      assert {:ok, result} =
               Runtime.run(PostPatchWorkflow, replay_task(6), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end

    test "a trailing deprecated marker is ignored at the end of execution" do
      history =
        base_events() ++
          [activity_event("new", 4), patch_marker_event(5, true), workflow_task_started(6)]

      assert {:ok, result} =
               Runtime.run(PostPatchWorkflow, replay_task(6), history, runtime_options())

      assert [%{command_type: :COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION}] = result.commands
    end
  end

  defp runtime_options, do: [namespace: "default", task_queue: "test"]

  defp patch_marker_event(event_id, deprecated?) do
    event(
      event_id,
      :EVENT_TYPE_MARKER_RECORDED,
      :marker_recorded_event_attributes,
      %V1.MarkerRecordedEventAttributes{
        marker_name: "Version",
        details: %{
          "id" => encode(["patch:v2"]),
          "data" => encode([%{"patch_id" => "v2", "deprecated" => deprecated?}])
        },
        workflow_task_completed_event_id: 3
      }
    )
  end

  defp activity_event(type, event_id) do
    event(
      event_id,
      :EVENT_TYPE_ACTIVITY_TASK_SCHEDULED,
      :activity_task_scheduled_event_attributes,
      %V1.ActivityTaskScheduledEventAttributes{
        activity_id: "activity-1",
        activity_type: %ActivityType{name: type},
        task_queue: %TaskQueue{name: "test"},
        workflow_task_completed_event_id: 3
      }
    )
  end

  defp task do
    %PollWorkflowTaskQueueResponse{
      task_token: "task-token",
      workflow_execution: %WorkflowExecution{workflow_id: "workflow-id", run_id: "run-id"},
      workflow_type: %WorkflowType{name: "patch-workflow"},
      workflow_execution_task_queue: %TaskQueue{name: "test"},
      previous_started_event_id: 0,
      started_event_id: 3,
      attempt: 1,
      queries: %{}
    }
  end

  defp replay_task(started_event_id),
    do: %{task() | previous_started_event_id: 3, started_event_id: started_event_id}

  defp base_events do
    [
      event(
        1,
        :EVENT_TYPE_WORKFLOW_EXECUTION_STARTED,
        :workflow_execution_started_event_attributes,
        %V1.WorkflowExecutionStartedEventAttributes{
          workflow_type: %WorkflowType{name: "patch-workflow"},
          task_queue: %TaskQueue{name: "test"},
          input: encode([]),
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
      workflow_task_started(3)
    ]
  end

  defp workflow_task_started(id) do
    event(
      id,
      :EVENT_TYPE_WORKFLOW_TASK_STARTED,
      :workflow_task_started_event_attributes,
      %V1.WorkflowTaskStartedEventAttributes{history_size_bytes: 100}
    )
  end

  defp event(id, type, field, attrs) do
    %V1.HistoryEvent{
      event_id: id,
      event_type: type,
      event_time: %Google.Protobuf.Timestamp{seconds: 1_700_000_000 + id},
      attributes: {field, attrs}
    }
  end

  defp encode(values), do: DataConverter.encode(DataConverter.ErlangTerm, values)
  defp decode(payloads), do: DataConverter.decode(DataConverter.ErlangTerm, payloads)
end
